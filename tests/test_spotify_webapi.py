"""Spotify web backend (hub/providers/spotify/webapi.py).

Offline tests replay synthetic responses (tests/fixtures/spotify/web) with respx through
tests.fakes.PassthroughHttp, which maps 401/429/5xx/connection errors like the hub's real
ProviderHttp. Tests marked ``live`` talk to Spotify and only run with ``--live``.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
from collections.abc import AsyncIterator, Iterator
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from hub.core.clock import SystemClock
from hub.core.models import ArtworkRef
from hub.providers.base import AuthExpired, ProviderContext, ProviderUnavailable, RateLimited
from hub.providers.spotify import SpotifyConfig, webapi
from hub.providers.spotify.webapi import (
    CLIENT_TOKEN_URL,
    GRAPHQL_URL,
    HASH_CACHE_KEY,
    SPOTAPI_TOTP_SECRET,
    SPOTAPI_TOTP_VERSION,
    TOKEN_URL,
    WEB_PLAYER_URL,
    SpotifyWebClient,
    WebMode,
    chunk_urls,
    find_operation_hashes,
    image_key,
    image_url_for_key,
    main_bundle_url,
    map_playlist_response,
    map_search_response,
    map_track_data,
    map_track_response,
    parse_totp_secret,
    parse_web_player_page,
    pick_artwork,
    totp,
    totp_key,
)
from tests.fakes import (
    FakeClock,
    MemoryCache,
    MemorySecrets,
    MemoryTrackIndex,
    PassthroughHttp,
    make_provider_context,
    thread_runner,
)

WEB = Path(__file__).parent / "fixtures" / "spotify" / "web"
CDN = "https://open.spotifycdn.com/cdn/build/web-player/"
BUNDLE_URL = CDN + "web-player.f00dcafe.js"
ALBUM_CHUNK_URL = CDN + "xpui-routes-album.aaa11111.js"
TRACK_CHUNK_URL = CDN + "xpui-routes-track.bbb22222.js"
SEARCH_CHUNK_URL = CDN + "xpui-routes-search.ccc33333.js"
VENDOR_CHUNK_URL = CDN + "vendors~xpui.ddd44444.js"
SEARCH_HASH = "1" * 64
TRACK_HASH = "2" * 64
PLAYLIST_HASH = "3" * 64
CLIENT_VERSION = "1.2.99.123.gfixture0"
CLIENT_ID = "fixtureclientid00000000000000000"
NOW = FakeClock().time()


def fixture_text(name: str) -> str:
    return (WEB / name).read_text(encoding="utf-8")


def fixture_json(name: str) -> Any:
    return json.loads(fixture_text(name))


def uri(n: int) -> str:
    return f"spotify:track:{n:022d}"


class SpotifyMock:
    """respx routes for the whole web-player flow. ``queue`` overrides the next GraphQL
    answers (a Response, or an exception to raise)."""

    def __init__(self, router: respx.MockRouter) -> None:
        cookie_headers = [
            ("set-cookie", "sp_t=fixture-device-id; path=/; domain=.spotify.com; secure"),
            ("set-cookie", "sp_t=fixture-device-id; Max-Age=31536000; Path=/; Domain=.spotify.com"),
            ("set-cookie", "sp_landing=x; path=/; domain=.spotify.com"),
        ]
        self.home = router.get(WEB_PLAYER_URL).mock(
            return_value=httpx.Response(200, text=fixture_text("home.html"), headers=cookie_headers)
        )
        self.token = router.get(TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fixture_json("token.json"))
        )
        self.client_token = router.post(CLIENT_TOKEN_URL).mock(
            return_value=httpx.Response(200, json=fixture_json("clienttoken.json"))
        )
        self.bundle = router.get(BUNDLE_URL).mock(
            return_value=httpx.Response(200, text=fixture_text("web-player.js"))
        )
        self.track_chunk = router.get(TRACK_CHUNK_URL).mock(
            return_value=httpx.Response(200, text=fixture_text("xpui-routes-track.js"))
        )
        self.search_chunk = router.get(SEARCH_CHUNK_URL).mock(
            return_value=httpx.Response(200, text="/* no operations here */")
        )
        self.album_chunk = router.get(ALBUM_CHUNK_URL).mock(
            return_value=httpx.Response(200, text="/* album */")
        )
        self.vendor_chunk = router.get(VENDOR_CHUNK_URL).mock(
            return_value=httpx.Response(200, text="/* vendors */")
        )
        self.graphql = router.post(GRAPHQL_URL).mock(side_effect=self._graphql)
        self.search_body: Any = fixture_json("search_desktop.json")
        self.track_body: Any = fixture_json("get_track.json")
        self.queue: list[httpx.Response | Exception] = []
        self.playlist_body: Any = fixture_json("fetch_playlist.json")
        self.playlist_variables: list[dict[str, Any]] = []

    def _playlist(self, variables: dict[str, Any]) -> httpx.Response:
        """``fetchPlaylist`` answering the requested slice of ``playlist_body``."""
        self.playlist_variables.append(variables)
        body = json.loads(json.dumps(self.playlist_body))
        content = body["data"]["playlistV2"].get("content")
        if content is not None:
            start, size = variables["offset"], variables["limit"]
            content["items"] = content["items"][start : start + size]
        return httpx.Response(200, json=body)

    def _graphql(self, request: httpx.Request) -> httpx.Response:
        if self.queue:
            nxt = self.queue.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt
        op = request.url.params.get("operationName")
        if op == "searchDesktop":
            return httpx.Response(200, json=self.search_body)
        if op == "getTrack":
            return httpx.Response(200, json=self.track_body)
        if op == "fetchPlaylist":
            return self._playlist(json.loads(request.url.params["variables"]))
        return httpx.Response(400, json={"errors": [{"message": f"unknown operation {op}"}]})


class Env:
    def __init__(self, tmp_path: Path, http: PassthroughHttp) -> None:
        self.tmp_path = tmp_path
        self.http = http
        self.clock = FakeClock()
        self.cache = MemoryCache(self.clock)
        self.clients: list[SpotifyWebClient] = []
        self.ctx: ProviderContext | None = None

    def client(
        self, *, mode: WebMode = "anonymous", secrets: dict[str, str] | None = None
    ) -> SpotifyWebClient:
        self.ctx = make_provider_context(
            "spotify",
            SpotifyConfig(web=mode),
            self.tmp_path / "data",
            http=self.http,
            cache=self.cache,
            secrets=MemorySecrets(secrets or {}),
            clock=self.clock,
        )
        client = SpotifyWebClient(self.ctx, mode=mode)
        self.clients.append(client)
        return client


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as r:
        yield r


@pytest.fixture
def mock(router: respx.MockRouter) -> SpotifyMock:
    return SpotifyMock(router)


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    http = PassthroughHttp()
    e = Env(tmp_path, http)
    try:
        yield e
    finally:
        for client in e.clients:
            await client.aclose()
        await http.aclose()


# --------------------------------------------------------------------------------------
# TOTP
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("at", "code8"),
    [
        (59, "94287082"),
        (1111111109, "07081804"),
        (1111111111, "14050471"),
        (1234567890, "89005924"),
        (2000000000, "69279037"),
        (20000000000, "65353130"),
    ],
)
def test_totp_rfc6238_sha1_vectors(at: int, code8: str) -> None:
    key = b"12345678901234567890"
    assert totp(key, at, digits=8) == code8
    assert totp(key, at) == code8[-6:]


def test_totp_key_matches_spotapi_transform() -> None:
    assert totp_key([44, 55, 47]) == b"376136"  # 44^9, 55^10, 47^11
    assert totp_key([0] * 34)[-1:] == b"9"  # the XOR pad wraps after 33 bytes
    # SpotAPI's exact steps: decimal string -> hex -> base32 for pyotp, which decodes to
    # the HMAC key. They must land on the same bytes.
    transformed = [e ^ ((t % 33) + 9) for t, e in enumerate(SPOTAPI_TOTP_SECRET)]
    joined = "".join(str(n) for n in transformed)
    secret = base64.b32encode(bytes.fromhex(joined.encode().hex())).decode().rstrip("=")
    pyotp_key = base64.b32decode(secret + "=" * (-len(secret) % 8), casefold=True)
    assert pyotp_key == totp_key(SPOTAPI_TOTP_SECRET)
    assert SPOTAPI_TOTP_VERSION == 61


def test_parse_totp_secret() -> None:
    assert parse_totp_secret("62:1,2, 3") == (62, (1, 2, 3))
    assert parse_totp_secret(' {"61": [1], "70": [5, 6], "x": [9]} ') == (70, (5, 6))
    for bad in ("abc", "1:300", "1:", "{}", '{"x": [1]}', '{"1": "nope"}', "{not json", "1:a,b"):
        with pytest.raises(ValueError):
            parse_totp_secret(bad)


# --------------------------------------------------------------------------------------
# Page and bundle parsing
# --------------------------------------------------------------------------------------


def test_parse_web_player_page() -> None:
    version, scripts = parse_web_player_page(fixture_text("home.html"))

    assert version == CLIENT_VERSION
    assert BUNDLE_URL in scripts
    assert main_bundle_url(scripts) == BUNDLE_URL
    assert main_bundle_url(["https://x/vendor~web-player.1.js"]) is None


@pytest.mark.parametrize(
    "page",
    [
        "<html><script src='a.js'></script></html>",
        '<script id="appServerConfig" type="text/plain">!!!notbase64</script>',
        '<script id="appServerConfig" type="text/plain">'
        + base64.b64encode(b'{"appName": "x"}').decode()
        + "</script>",
    ],
)
def test_parse_web_player_page_rejects_changed_pages(page: str) -> None:
    with pytest.raises(ValueError):
        parse_web_player_page(page)


def test_find_operation_hashes() -> None:
    js = fixture_text("web-player.js")
    assert find_operation_hashes(js, ["searchDesktop", "getTrack", "addToLibrary"]) == {
        "searchDesktop": SEARCH_HASH,
        "addToLibrary": "4" * 64,
    }
    assert find_operation_hashes(fixture_text("xpui-routes-track.js"), ["getTrack"]) == {
        "getTrack": TRACK_HASH
    }


def test_chunk_urls_put_hinted_chunks_first() -> None:
    js = fixture_text("web-player.js")
    assert chunk_urls(js, BUNDLE_URL, ("search", "track")) == [
        TRACK_CHUNK_URL,
        SEARCH_CHUNK_URL,
        ALBUM_CHUNK_URL,
        VENDOR_CHUNK_URL,
    ]
    assert chunk_urls("no maps here", BUNDLE_URL) == []
    # Chunk names that could escape the bundle folder are dropped.
    sneaky = '{1:"../../evil",2:"ok"}{1:"abcdef12",2:"abcdef34"}'
    assert chunk_urls(sneaky, BUNDLE_URL) == [CDN + "ok.abcdef34.js"]


# --------------------------------------------------------------------------------------
# Mapping
# --------------------------------------------------------------------------------------


def _cover(*widths: int | None) -> dict[str, Any]:
    return {
        "sources": [
            {"url": f"https://i.scdn.co/image/{i:040x}", "width": w, "height": w}
            for i, w in enumerate(widths)
        ]
    }


def test_pick_artwork_prefers_the_300px_source() -> None:
    def chosen(*widths: int | None) -> str | None:
        ref = pick_artwork(_cover(*widths))
        return ref.url if ref else None

    assert chosen(640, 300, 64) == f"https://i.scdn.co/image/{1:040x}"
    assert chosen(640, 64) == f"https://i.scdn.co/image/{0:040x}"  # never upscale 64 px
    assert chosen(64) == f"https://i.scdn.co/image/{0:040x}"
    assert chosen(None, 64) == f"https://i.scdn.co/image/{0:040x}"
    assert pick_artwork({"sources": [{"url": "http://insecure/x.jpg", "width": 300}]}) is None
    assert pick_artwork({"sources": []}) is None
    assert pick_artwork(None) is None


def test_image_keys() -> None:
    image_id = "ab67616d00001e02" + "a" * 24
    assert image_key(f"https://i.scdn.co/image/{image_id}") == image_id
    assert image_url_for_key(image_id) == f"https://i.scdn.co/image/{image_id}"
    hashed = image_key("https://mosaic.scdn.co/300/abc")
    assert hashed.startswith("u") and len(hashed) == 41
    assert hashed == image_key("https://mosaic.scdn.co/300/abc")
    assert image_url_for_key(hashed) is None


def test_map_track_data_edge_cases() -> None:
    base = {"__typename": "Track", "uri": uri(5), "name": "Song - Live"}
    track = map_track_data(base)
    assert track is not None
    assert (track.title, track.mix, track.artists, track.album, track.artwork) == (
        "Song",
        "Live",
        [],
        None,
        None,
    )
    assert map_track_data({**base, "__typename": "Episode"}) is None
    assert map_track_data({"name": "no id"}) is None
    assert map_track_data(["not", "a", "dict"]) is None
    assert map_track_data({"id": "0000000000000000000005", "name": ""}).title == "Unknown title"  # type: ignore[union-attr]

    dated = map_track_data(
        {
            **base,
            "albumOfTrack": {"date": {"isoString": "2001-01-01T00:00:00Z", "precision": "YEAR"}},
        }
    )
    assert dated is not None
    assert (dated.release_date, dated.extras) == (None, {"year": 2001})
    bad_isrc = map_track_data({**base, "isrc": "NOT-AN-ISRC"})
    assert bad_isrc is not None and bad_isrc.isrc is None


def test_map_search_response_shapes() -> None:
    track = {"__typename": "Track", "uri": uri(9), "name": "Older Shape"}
    older = {"data": {"searchV2": {"tracks": {"items": [{"data": track}, {"data": track}]}}}}
    assert [t.key for t in map_search_response(older)] == [uri(9)]  # deduplicated
    assert map_search_response({"data": {"searchV2": {"tracksV2": {"items": []}}}}) == []
    assert map_search_response({"data": {"searchV2": {}}}) == []
    with pytest.raises(ProviderUnavailable):
        map_search_response({"data": {}})
    with pytest.raises(ProviderUnavailable):
        map_track_response({"errors": []})
    assert map_track_response({"data": {"trackUnion": None}}) is None


# --------------------------------------------------------------------------------------
# The anonymous flow end to end
# --------------------------------------------------------------------------------------


async def test_anonymous_search_maps_tracks(mock: SpotifyMock, env: Env) -> None:
    client = env.client()

    tracks = await client.search_tracks("opus", limit=10)

    assert [t.key for t in tracks] == [uri(6), uri(71), uri(73)]  # the episode is skipped
    opus, remix, hold = tracks
    assert (opus.provider, opus.title, opus.mix, opus.artists) == (
        "spotify",
        "Opus",
        "Extended Mix",
        ["Eric Prydz"],
    )
    assert (opus.album, opus.duration_ms, opus.isrc, opus.playable) == (
        "Opus",
        543_000,
        None,
        False,
    )
    image_id = "ab67616d00001e02" + "a" * 24
    assert opus.artwork == ArtworkRef(
        provider="spotify", key=image_id, url=f"https://i.scdn.co/image/{image_id}"
    )
    assert opus.web_url == "https://open.spotify.com/track/0000000000000000000006"
    assert opus.extras == {}

    assert (remix.mix, remix.remixers, remix.artists) == (
        "Four Tet Remix",
        ["Four Tet"],
        ["Eric Prydz", "Four Tet"],
    )
    assert (remix.isrc, remix.duration_ms, remix.extras) == (
        "SEAB12345678",
        401_000,
        {"explicit": True},
    )
    assert remix.artwork is not None
    assert remix.artwork.url == "https://i.scdn.co/image/ab67616d0000b273" + "c" * 24

    assert (hold.title, hold.mix, hold.artwork, hold.album) == (
        "Opus No. 1",
        None,
        None,
        "Hold Music",
    )
    assert hold.artists == ["Tim Carleton", "Darrick Deel"]
    assert hold.extras == {"playable_on_spotify": False}


async def test_token_request_follows_spotapi(mock: SpotifyMock, env: Env) -> None:
    await env.client().search_tracks("opus")

    request = mock.token.calls.last.request
    code = totp(totp_key(SPOTAPI_TOTP_SECRET), NOW)
    assert dict(request.url.params) == {
        "reason": "init",
        "productType": "web-player",
        "totp": code,
        "totpServer": code,
        "totpVer": "61",
    }
    assert request.headers["cookie"] == "sp_t=fixture-device-id"
    assert "Chrome/" in request.headers["user-agent"]

    payload = json.loads(mock.client_token.calls.last.request.content)
    assert payload["client_data"]["client_version"] == CLIENT_VERSION
    assert payload["client_data"]["client_id"] == CLIENT_ID
    assert payload["client_data"]["js_sdk_data"]["device_id"] == "fixture-device-id"


async def test_graphql_request_shape(mock: SpotifyMock, env: Env) -> None:
    await env.client().search_tracks("  opus  ", limit=10)

    request = mock.graphql.calls.last.request
    assert request.headers["authorization"] == "Bearer FIXTURE-ANON-ACCESS-TOKEN"
    assert request.headers["client-token"] == "FIXTURE-CLIENT-TOKEN"
    assert request.headers["spotify-app-version"] == CLIENT_VERSION
    assert request.headers["accept-language"] == "en"
    params = request.url.params
    assert params["operationName"] == "searchDesktop"
    variables = json.loads(params["variables"])
    assert (variables["searchTerm"], variables["offset"], variables["limit"]) == ("opus", 0, 10)
    assert json.loads(params["extensions"]) == {
        "persistedQuery": {"version": 1, "sha256Hash": SEARCH_HASH}
    }


async def test_hashes_come_from_the_bundle_and_one_hinted_chunk(
    mock: SpotifyMock, env: Env
) -> None:
    await env.client().search_tracks("opus")

    assert mock.bundle.call_count == 1
    assert mock.track_chunk.call_count == 1  # getTrack lives in the track route chunk
    assert (mock.search_chunk.call_count, mock.album_chunk.call_count) == (0, 0)
    assert mock.vendor_chunk.call_count == 0
    assert await env.cache.get(HASH_CACHE_KEY) == {
        "searchDesktop": SEARCH_HASH,
        "getTrack": TRACK_HASH,
        "fetchPlaylist": PLAYLIST_HASH,  # optional: picked up from the main bundle
    }

    second = env.client()  # same provider cache: no bundle scan
    await second.search_tracks("opus")
    assert mock.bundle.call_count == 1
    assert mock.home.call_count == 2


async def test_tokens_are_cached_until_they_expire(mock: SpotifyMock, env: Env) -> None:
    client = env.client()
    await client.search_tracks("opus")
    await client.search_tracks("opus")

    assert (mock.home.call_count, mock.token.call_count, mock.client_token.call_count) == (1, 1, 1)
    assert mock.graphql.call_count == 2

    env.clock.advance(3580)  # within 30 s of accessTokenExpirationTimestampMs
    await client.search_tracks("opus")

    assert mock.token.call_count == 2
    assert (mock.home.call_count, mock.client_token.call_count) == (1, 1)
    expected = totp(totp_key(SPOTAPI_TOTP_SECRET), NOW + 3580)
    assert mock.token.calls.last.request.url.params["totp"] == expected


async def test_get_track_lookup(mock: SpotifyMock, env: Env) -> None:
    client = env.client()

    track = await client.get_track("0000000000000000000013")

    assert track is not None
    assert (track.key, track.title, track.mix, track.remixers) == (
        uri(13),
        "Turn Me On",
        "Kerri Chandler Dub",
        ["Kerri Chandler"],
    )
    assert track.artists == ["Kerri Chandler", "Guest Vocalist"]
    assert (track.album, track.release_date, track.isrc, track.duration_ms) == (
        "Turn Me On (Remixes)",
        date(2019, 5, 17),
        "USABC1912345",
        412_000,
    )
    assert track.artwork is not None
    assert track.artwork.key == "ab67616d00001e02" + "b" * 24
    request = mock.graphql.calls.last.request
    assert request.url.params["operationName"] == "getTrack"
    assert json.loads(request.url.params["variables"]) == {"uri": uri(13)}
    assert (
        json.loads(request.url.params["extensions"])["persistedQuery"]["sha256Hash"] == TRACK_HASH
    )

    again = await client.get_track(uri(13))  # URIs work too
    assert again is not None and again.key == uri(13)


async def test_get_track_not_found(mock: SpotifyMock, env: Env) -> None:
    mock.track_body = fixture_json("get_track_not_found.json")
    client = env.client()

    assert await client.get_track("0000000000000000000013") is None
    calls = mock.graphql.call_count
    assert await client.get_track("not a track id") is None
    assert mock.graphql.call_count == calls


async def test_empty_query_makes_no_request(mock: SpotifyMock, env: Env) -> None:
    assert await env.client().search_tracks("   ") == []
    assert mock.home.call_count == 0


# --------------------------------------------------------------------------------------
# Error mapping and recovery
# --------------------------------------------------------------------------------------


async def test_401_twice_is_auth_expired_then_cooldown(mock: SpotifyMock, env: Env) -> None:
    mock.queue.extend([httpx.Response(401), httpx.Response(401)])
    client = env.client()

    with pytest.raises(AuthExpired, match="fresh web-player token"):
        await client.search_tracks("opus")
    assert mock.token.call_count == 2  # one refresh, like SpotAPI

    with pytest.raises(AuthExpired, match="cooling down"):
        await client.search_tracks("opus")
    assert (mock.token.call_count, mock.graphql.call_count) == (2, 2)

    env.clock.advance(301)
    assert len(await client.search_tracks("opus")) == 3


async def test_401_once_refreshes_the_token(mock: SpotifyMock, env: Env) -> None:
    mock.queue.append(httpx.Response(401))

    assert len(await env.client().search_tracks("opus")) == 3
    assert mock.token.call_count == 2


async def test_403_is_treated_like_401(mock: SpotifyMock, env: Env) -> None:
    mock.queue.extend([httpx.Response(403), httpx.Response(403)])

    with pytest.raises(AuthExpired):
        await env.client().search_tracks("opus")
    assert mock.token.call_count == 2


async def test_429_is_rate_limited_and_honours_retry_after(mock: SpotifyMock, env: Env) -> None:
    mock.queue.append(httpx.Response(429, headers={"Retry-After": "120"}))
    client = env.client()

    with pytest.raises(RateLimited) as first:
        await client.search_tracks("opus")
    assert first.value.retry_after == 120.0

    env.clock.advance(60)
    with pytest.raises(RateLimited, match="cooling down") as second:
        await client.search_tracks("opus")
    assert second.value.retry_after == pytest.approx(60.0)
    assert mock.graphql.call_count == 1

    env.clock.advance(61)
    assert len(await client.search_tracks("opus")) == 3


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (httpx.Response(502), "upstream 502"),
        (httpx.Response(404), "answered HTTP 404"),
        (httpx.Response(200, text="<html>not json</html>"), "no JSON object"),
        (
            httpx.Response(200, json={"data": None, "errors": [{"message": "Something broke"}]}),
            "searchDesktop failed: Something broke",
        ),
        (httpx.ConnectError("connection refused"), "ConnectError"),
        (httpx.ReadTimeout("slow"), "ReadTimeout"),
    ],
)
async def test_other_failures_are_provider_unavailable(
    mock: SpotifyMock, env: Env, answer: httpx.Response | Exception, message: str
) -> None:
    mock.queue.append(answer)
    client = env.client()

    with pytest.raises(ProviderUnavailable, match=message):
        await client.search_tracks("opus")
    with pytest.raises(ProviderUnavailable, match="cooling down"):
        await client.search_tracks("opus")

    env.clock.advance(16)
    assert len(await client.search_tracks("opus")) == 3


async def test_unexpected_errors_become_provider_unavailable(
    mock: SpotifyMock, env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    def explode(body: Any) -> Any:
        raise KeyError("surprise")

    monkeypatch.setattr(webapi, "map_search_response", explode)

    with pytest.raises(ProviderUnavailable, match=r"web backend error \(KeyError\)"):
        await env.client().search_tracks("opus")


async def test_stale_persisted_query_hash_is_rediscovered(mock: SpotifyMock, env: Env) -> None:
    mock.queue.append(httpx.Response(400, json=fixture_json("persisted_query_not_found.json")))

    assert len(await env.client().search_tracks("opus")) == 3
    assert mock.bundle.call_count == 2


async def test_unknown_persisted_query_gives_up_after_one_rescan(
    mock: SpotifyMock, env: Env
) -> None:
    gone = fixture_json("persisted_query_not_found.json")
    mock.queue.extend([httpx.Response(200, json=gone), httpx.Response(200, json=gone)])

    with pytest.raises(ProviderUnavailable, match="persisted query not found"):
        await env.client().search_tracks("opus")
    assert (mock.bundle.call_count, mock.graphql.call_count) == (2, 2)


async def test_rejected_client_token_is_renewed(mock: SpotifyMock, env: Env) -> None:
    mock.queue.append(httpx.Response(400, headers={"client-token-error": "INVALID_CLIENTTOKEN"}))

    assert len(await env.client().search_tracks("opus")) == 3
    assert (mock.client_token.call_count, mock.token.call_count) == (2, 1)


async def test_client_token_not_granted(mock: SpotifyMock, env: Env) -> None:
    mock.client_token.return_value = httpx.Response(200, json={"response_type": "RESPONSE_UNKNOWN"})

    with pytest.raises(ProviderUnavailable, match="client token not granted"):
        await env.client().search_tracks("opus")


@pytest.mark.parametrize("status", [400, 403])
async def test_refused_token_is_auth_expired(mock: SpotifyMock, env: Env, status: int) -> None:
    mock.token.return_value = httpx.Response(status, json={"error": {"message": "Invalid TOTP"}})

    with pytest.raises(AuthExpired, match="TOTP secret is probably outdated"):
        await env.client().search_tracks("opus")
    assert mock.graphql.call_count == 0


async def test_token_endpoint_without_token(mock: SpotifyMock, env: Env) -> None:
    mock.token.return_value = httpx.Response(200, json={"isAnonymous": True})

    with pytest.raises(ProviderUnavailable, match="without accessToken"):
        await env.client().search_tracks("opus")


async def test_changed_web_player_page(mock: SpotifyMock, env: Env) -> None:
    mock.home.return_value = httpx.Response(200, text="<html>redesigned</html>")

    with pytest.raises(ProviderUnavailable, match="web player page changed"):
        await env.client().search_tracks("opus")


async def test_web_player_page_refused(mock: SpotifyMock, env: Env) -> None:
    mock.home.return_value = httpx.Response(403, text="captcha")

    with pytest.raises(ProviderUnavailable, match=r"open\.spotify\.com answered HTTP 403"):
        await env.client().search_tracks("opus")


async def test_operation_hash_missing_everywhere(mock: SpotifyMock, env: Env) -> None:
    mock.bundle.return_value = httpx.Response(200, text="/* nothing useful */")

    with pytest.raises(ProviderUnavailable, match="hash for searchDesktop not found"):
        await env.client().search_tracks("opus")


async def test_missing_chunk_does_not_stop_the_scan(mock: SpotifyMock, env: Env) -> None:
    mock.track_chunk.return_value = httpx.Response(404)
    mock.album_chunk.return_value = httpx.Response(200, text=fixture_text("xpui-routes-track.js"))
    client = env.client()

    await client.search_tracks("opus")
    assert await client.get_track("0000000000000000000013") is not None
    assert mock.album_chunk.call_count == 1


async def test_token_fetch_survives_a_caller_timeout(mock: SpotifyMock, env: Env) -> None:
    gate = asyncio.Event()

    async def slow_token(request: httpx.Request) -> httpx.Response:
        await gate.wait()
        return httpx.Response(200, json=fixture_json("token.json"))

    mock.token.side_effect = slow_token
    client = env.client()

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(client.search_tracks("opus"), 0.05)
    gate.set()

    assert len(await client.search_tracks("opus")) == 3
    assert mock.token.call_count == 1  # the first fetch finished in the background


async def test_aclose_stops_background_work(mock: SpotifyMock, env: Env) -> None:
    async def never(request: httpx.Request) -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    mock.token.side_effect = never
    client = env.client()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(client.search_tracks("opus"), 0.05)

    await client.aclose()

    with pytest.raises(ProviderUnavailable, match="stopped"):
        await client.search_tracks("opus")


# --------------------------------------------------------------------------------------
# Cookie mode and secrets
# --------------------------------------------------------------------------------------


async def test_cookie_mode_sends_sp_dc(mock: SpotifyMock, env: Env) -> None:
    mock.token.return_value = httpx.Response(200, json=fixture_json("token_user.json"))
    client = env.client(mode="cookie", secrets={"sp_dc": "sp_dc=AQ-fixture_cookie"})

    assert len(await client.search_tracks("opus")) == 3

    cookie = mock.token.calls.last.request.headers["cookie"]
    assert cookie == "sp_t=fixture-device-id; sp_dc=AQ-fixture_cookie"
    graphql = mock.graphql.calls.last.request
    assert graphql.headers["authorization"] == "Bearer FIXTURE-USER-ACCESS-TOKEN"
    # sp_dc only ever goes to the token endpoint (the shared client's jar may replay the
    # page's own sp_t cookie, but never a cookie we only sent).
    assert "sp_dc" not in graphql.headers.get("cookie", "")
    assert "sp_dc" not in mock.home.calls.last.request.headers.get("cookie", "")


async def test_cookie_mode_without_sp_dc(mock: SpotifyMock, env: Env) -> None:
    with pytest.raises(AuthExpired, match="SPOTIFY_SP_DC"):
        await env.client(mode="cookie").search_tracks("opus")
    assert mock.token.call_count == 0


async def test_cookie_mode_rejects_bad_cookie_values(mock: SpotifyMock, env: Env) -> None:
    with pytest.raises(AuthExpired, match="invalid characters"):
        await env.client(mode="cookie", secrets={"sp_dc": "abc;\r\nX-Evil: 1"}).search_tracks("x")
    assert mock.token.call_count == 0


async def test_cookie_mode_needs_a_user_token(mock: SpotifyMock, env: Env) -> None:
    client = env.client(mode="cookie", secrets={"sp_dc": "AQ-expired"})

    with pytest.raises(AuthExpired, match="sp_dc cookie was not accepted"):
        await client.search_tracks("opus")


async def test_totp_secret_override(mock: SpotifyMock, env: Env) -> None:
    await env.client(secrets={"totp_secret": "99:1,2,3"}).search_tracks("opus")

    params = mock.token.calls.last.request.url.params
    assert params["totpVer"] == "99"
    assert params["totp"] == totp(totp_key((1, 2, 3)), NOW)


async def test_malformed_totp_override_falls_back(
    mock: SpotifyMock, env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        await env.client(secrets={"totp_secret": "garbage"}).search_tracks("opus")

    assert mock.token.calls.last.request.url.params["totpVer"] == "61"
    assert "ignoring the totp_secret override" in caplog.text
    assert "garbage" not in caplog.text


async def test_secrets_never_reach_the_logs(
    mock: SpotifyMock, env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    mock.token.return_value = httpx.Response(200, json=fixture_json("token_user.json"))
    with caplog.at_level(logging.DEBUG):
        await env.client(mode="cookie", secrets={"sp_dc": "AQ-secret-cookie"}).search_tracks("x")

    for secret in ("AQ-secret-cookie", "FIXTURE-USER-ACCESS-TOKEN", "FIXTURE-CLIENT-TOKEN"):
        assert secret not in caplog.text


# --------------------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------------------


async def test_fetch_image(router: respx.MockRouter, env: Env) -> None:
    router.get("https://i.scdn.co/image/abc").mock(
        return_value=httpx.Response(200, content=b"\xff\xd8jpeg")
    )
    router.get("https://i.scdn.co/image/gone").mock(return_value=httpx.Response(404))
    router.get("https://i.scdn.co/image/broken").mock(return_value=httpx.Response(500))
    router.get("https://i.scdn.co/image/empty").mock(return_value=httpx.Response(200))
    client = env.client()

    assert await client.fetch_image("https://i.scdn.co/image/abc") == b"\xff\xd8jpeg"
    assert await client.fetch_image("https://i.scdn.co/image/gone") is None
    assert await client.fetch_image("https://i.scdn.co/image/empty") is None
    with pytest.raises(ProviderUnavailable):
        await client.fetch_image("https://i.scdn.co/image/broken")
    # Not Spotify's image CDN (or not https): never fetched.
    assert await client.fetch_image("https://evil.example.com/x.jpg") is None
    assert await client.fetch_image("http://i.scdn.co/image/abc") is None
    assert await client.fetch_image("https://i.scdn.co.evil.example/x") is None


# --------------------------------------------------------------------------------------
# Live (skipped unless --live; not part of the offline suite)
# --------------------------------------------------------------------------------------


def _live_context(
    tmp_path: Path, secrets: dict[str, str]
) -> tuple[ProviderContext, PassthroughHttp]:
    http = PassthroughHttp()  # httpx honours HTTPS_PROXY from the environment
    ctx = ProviderContext(
        provider_id="spotify",
        config=SpotifyConfig(),
        http=http,
        cache=MemoryCache(),
        index=MemoryTrackIndex(),
        secrets=MemorySecrets(secrets),
        log=logging.getLogger("test.live.spotify"),
        clock=SystemClock(),  # the TOTP must use the real time
        data_dir=tmp_path,
        run_sync=thread_runner,
    )
    return ctx, http


@pytest.mark.live
async def test_live_anonymous_search(tmp_path: Path) -> None:
    secrets = (
        {"totp_secret": os.environ["SPOTIFY_TOTP_SECRET"]}
        if "SPOTIFY_TOTP_SECRET" in os.environ
        else {}
    )
    ctx, http = _live_context(tmp_path, secrets)
    client = SpotifyWebClient(ctx, mode="anonymous")
    try:
        tracks = await client.search_tracks("daft punk one more time", limit=5)
        assert tracks, "anonymous search returned nothing"
        assert all(t.key.startswith("spotify:track:") for t in tracks)
        found = await client.get_track(tracks[0].key)
        assert found is not None and found.key == tracks[0].key
    finally:
        await client.aclose()
        await http.aclose()


@pytest.mark.live
async def test_live_cookie_search(tmp_path: Path) -> None:
    sp_dc = os.environ.get("SPOTIFY_SP_DC")
    if not sp_dc:
        pytest.skip("set SPOTIFY_SP_DC to test cookie mode")
    ctx, http = _live_context(tmp_path, {"sp_dc": sp_dc})
    client = SpotifyWebClient(ctx, mode="cookie")
    try:
        assert await client.search_tracks("eric prydz opus", limit=5)
    finally:
        await client.aclose()
        await http.aclose()


# --------------------------------------------------------------------------------------
# More edge cases
# --------------------------------------------------------------------------------------


async def test_concurrent_searches_share_one_bootstrap(mock: SpotifyMock, env: Env) -> None:
    client = env.client()

    results = await asyncio.gather(*(client.search_tracks(q) for q in ("a", "b", "c")))

    assert [len(r) for r in results] == [3, 3, 3]
    counts = (mock.home, mock.token, mock.client_token, mock.bundle, mock.track_chunk)
    assert [route.call_count for route in counts] == [1, 1, 1, 1, 1]
    assert mock.graphql.call_count == 3


async def test_page_and_client_token_are_renewed_when_old(mock: SpotifyMock, env: Env) -> None:
    client = env.client()
    await client.search_tracks("opus")

    env.clock.advance(6 * 3600 + 1)  # the page is reloaded after 6 h
    await client.search_tracks("opus")
    assert (mock.home.call_count, mock.token.call_count, mock.client_token.call_count) == (2, 2, 1)

    env.clock.advance(1_123_200)  # refresh_after_seconds of the client token
    await client.search_tracks("opus")
    assert mock.client_token.call_count == 2


async def test_device_id_falls_back_when_no_cookie(mock: SpotifyMock, env: Env) -> None:
    mock.home.return_value = httpx.Response(200, text=fixture_text("home.html"))

    await env.client().search_tracks("opus")

    cookie = mock.token.calls.last.request.headers["cookie"]
    assert cookie.startswith("sp_t=") and len(cookie) == len("sp_t=") + 32


async def test_image_size_and_host_limits(
    router: respx.MockRouter, env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(webapi, "MAX_IMAGE_BYTES", 4)
    router.get("https://i.scdn.co/image/big").mock(
        return_value=httpx.Response(200, content=b"12345")
    )
    router.get("https://mosaic.scdn.co/300/abc").mock(
        return_value=httpx.Response(200, content=b"1")
    )
    client = env.client()

    assert await client.fetch_image("https://i.scdn.co/image/big") is None
    assert await client.fetch_image("https://mosaic.scdn.co/300/abc") == b"1"
    for url in ("https://evilscdn.co/x", "https://scdn.co.evil.example/x", "ftp://i.scdn.co/x"):
        assert await client.fetch_image(url) is None, url


async def test_scripts_are_only_fetched_from_spotify_hosts(mock: SpotifyMock, env: Env) -> None:
    page = fixture_text("home.html").replace(
        "https://open.spotifycdn.com/cdn/build/web-player/web-player.f00dcafe.js",
        "https://cdn.evil.example/web-player/web-player.f00dcafe.js",
    )
    mock.home.return_value = httpx.Response(200, text=page)

    with pytest.raises(ProviderUnavailable, match="refusing to fetch a script"):
        await env.client().search_tracks("opus")


# --------------------------------------------------------------------------------------
# Public playlists (fetchPlaylist)
# --------------------------------------------------------------------------------------

PLAYLIST_ID = "37i9dQZF1DXcBWIGoYBM5M"


async def test_get_playlist_maps_tracks(mock: SpotifyMock, env: Env) -> None:
    found = await env.client().get_playlist(
        f"https://open.spotify.com/playlist/{PLAYLIST_ID}?si=abc", limit=50
    )

    assert found is not None
    assert (found.playlist_id, found.name, found.total) == (
        PLAYLIST_ID,
        "Fixture Public Playlist",
        4,
    )
    assert [t.key for t in found.tracks] == [uri(101), uri(102), uri(103)]  # episode skipped
    opus = found.tracks[0]
    assert (opus.title, opus.mix, opus.artists, opus.duration_ms) == (
        "Opus",
        "Extended Mix",
        ["Eric Prydz"],
        543000,
    )
    assert opus.artwork is not None and opus.artwork.url is not None
    assert opus.artwork.url.endswith("ab67616d00001e02" + "1" * 24)  # the 300 px cover
    assert mock.playlist_variables == [
        {
            "uri": f"spotify:playlist:{PLAYLIST_ID}",
            "offset": 0,
            "limit": 50,
            "enableWatchFeedEntrypoint": False,
        }
    ]
    assert mock.track_chunk.call_count == 0  # fetchPlaylist came from the main bundle


async def test_get_playlist_pages_through_the_items(
    mock: SpotifyMock, env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(webapi, "PLAYLIST_PAGE_SIZE", 2)
    found = await env.client().get_playlist(PLAYLIST_ID, limit=100)

    assert found is not None and [t.key for t in found.tracks] == [uri(101), uri(102), uri(103)]
    assert [v["offset"] for v in mock.playlist_variables] == [0, 2]
    capped = await env.client().get_playlist(PLAYLIST_ID, limit=1)
    assert capped is not None and [t.key for t in capped.tracks] == [uri(101)]


async def test_get_playlist_not_found_and_bad_ids(mock: SpotifyMock, env: Env) -> None:
    client = env.client()
    assert await client.get_playlist("not a playlist") is None
    assert mock.playlist_variables == []
    mock.playlist_body = fixture_json("fetch_playlist_not_found.json")
    assert await client.get_playlist(PLAYLIST_ID) is None


def test_map_playlist_response_shapes() -> None:
    with pytest.raises(ProviderUnavailable):
        map_playlist_response({"errors": []}, PLAYLIST_ID)
    assert map_playlist_response({"data": {"playlistV2": None}}, PLAYLIST_ID) == (None, 0)
    page, count = map_playlist_response(
        {"data": {"playlistV2": {"name": "", "content": {"items": [None, 5]}}}}, PLAYLIST_ID
    )
    assert page is not None and (page.name, page.tracks, page.total, count) == (
        f"Playlist {PLAYLIST_ID}",
        (),
        2,
        2,
    )


async def test_missing_playlist_hash_does_not_pause_search(mock: SpotifyMock, env: Env) -> None:
    mock.bundle.mock(
        return_value=httpx.Response(
            200, text=fixture_text("web-player.js").replace("fetchPlaylist", "somethingElse")
        )
    )
    client = env.client()
    with pytest.raises(ProviderUnavailable, match="fetchPlaylist"):
        await client.get_playlist(PLAYLIST_ID)
    scanned = mock.vendor_chunk.call_count + mock.album_chunk.call_count
    assert scanned >= 1  # the chunks were searched for it once

    assert await client.search_tracks("opus")  # no cool-down for search
    env.clock.advance(60)
    with pytest.raises(ProviderUnavailable):
        await client.get_playlist(PLAYLIST_ID)
    assert mock.vendor_chunk.call_count + mock.album_chunk.call_count == scanned  # no rescan
    assert mock.playlist_variables == []
