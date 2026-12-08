"""Beatport authorization (hub/providers/beatport/auth.py), against mocked endpoints.

Endpoint shapes follow beets-beatport4's tests/test_client_http.py and fixtures (commit
2b4cd07): the docs page and its scripts, ``POST /auth/login/`` echoing username and e-mail,
a 302 from ``/auth/o/authorize/`` whose Location carries ``?code=``, and the token JSON.
The docs page fixture mirrors the structure of the live page fetched on 2026-10-24. All
fixtures are synthetic.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
import respx

from hub.providers.base import AuthExpired, ProviderUnavailable, RateLimited
from hub.providers.beatport.auth import (
    AUTH_FAILURE_BACKOFF_S,
    CLIENT_ID_CACHE_KEY,
    NOT_LOGGED_IN_BACKOFF_S,
    REDIRECT_URI,
    RELOAD_INTERVAL_S,
    TRANSIENT_FAILURE_BACKOFF_S,
    BeatportAuth,
    TokenInfo,
    fetch_client_id,
    interactive_login,
    script_urls,
    token_from_response,
)
from tests.fakes import FakeClock, MemoryCache, MemorySecrets, PassthroughHttp

FIXTURES = Path(__file__).parent / "fixtures" / "beatport"
API = "https://api.beatport.com/v4"
STATIC = "https://api.beatport.com/static/btprt"
CLIENT_ID = "test-client-id-0GIvkClt"

USERNAME = "dj-user-7731"
PASSWORD = "pw-Sup3r-Secret!"
EMAIL = "testuser@example.com"
CODE = "authcode-QWERTY-123"
SESSION = "session-cookie-ZXCV"
CSRF = "csrf-cookie-ASDF"
FIXTURE_ACCESS = "fixture-access-token-abc123"
FIXTURE_REFRESH = "fixture-refresh-token-xyz789"
# Values that must never show up in a log line or an exception message.
SECRETS = (USERNAME, PASSWORD, EMAIL, CODE, SESSION, CSRF, FIXTURE_ACCESS, FIXTURE_REFRESH)

LOG = logging.getLogger("test.beatport.auth")


def fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def fixture_json(name: str) -> Any:
    return json.loads(fixture_text(name))


def stored_token(
    clock: FakeClock,
    *,
    access: str = "A1",
    refresh: str | None = "R1",
    expires_in: float = 3600.0,
) -> str:
    data: dict[str, Any] = {
        "access_token": access,
        "expires_at": clock.time() + expires_in,
        "scope": "app:docs user:dj",
        "token_type": "Bearer",
    }
    if refresh is not None:
        data["refresh_token"] = refresh
    return json.dumps(data)


def assert_no_secrets(*texts: str) -> None:
    for text in texts:
        for secret in SECRETS:
            assert secret not in text, f"secret leaked: {secret!r}"


class JarlessHttp(PassthroughHttp):
    """Forgets cookies before every request: proves the flow forwards the session cookie
    itself instead of relying on a shared cookie jar."""

    async def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
        self.client.cookies.clear()
        return await super().request(method, url, **kw)


class TokenEndpoint:
    """``POST /auth/o/token/``: authorization-code exchanges and refreshes, scripted."""

    def __init__(self) -> None:
        self.code_response: Callable[[], httpx.Response] = lambda: httpx.Response(
            200, json=fixture_json("token.json")
        )
        self.refresh_response: Callable[[], httpx.Response] = lambda: httpx.Response(
            200,
            json={
                "access_token": "A2",
                "refresh_token": "R2",
                "expires_in": 36000,
                "scope": "app:docs user:dj",
                "token_type": "Bearer",
            },
        )
        self.exchanges: list[httpx.Request] = []
        self.refreshes: list[httpx.Request] = []
        self.body_ignored = False  # a server that only reads the query string

    def __call__(self, request: httpx.Request) -> httpx.Response:
        form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
        if form.get("grant_type") == "refresh_token":
            self.refreshes.append(request)
            return self.refresh_response()
        fields = dict(request.url.params) if self.body_ignored else {**request.url.params, **form}
        if fields.get("grant_type") == "authorization_code":
            self.exchanges.append(request)
            if fields.get("code") != CODE:
                return httpx.Response(400, json={"error": "invalid_grant"})
            return self.code_response()
        return httpx.Response(400, json={"error": "unsupported_grant_type"})


class Beatport:
    """Mocked api.beatport.com: docs page, login, authorize and token endpoints."""

    def __init__(self, router: respx.MockRouter) -> None:
        self.tokens = TokenEndpoint()
        self.docs = router.get(f"{API}/docs/").mock(
            return_value=httpx.Response(200, text=fixture_text("docs_page.html"))
        )
        self.vendor_js = router.get(f"{STATIC}/0a1b2c3d4e5f60718293.js").mock(
            return_value=httpx.Response(200, text=fixture_text("docs_vendor.js"))
        )
        self.config_js = router.get(f"{STATIC}/97c81abf388d4876dadb.js").mock(
            return_value=httpx.Response(200, text=fixture_text("docs_config.js"))
        )
        self.bundle_js = router.get(f"{STATIC}/cf97cb38488437dfc387.js").mock(
            return_value=httpx.Response(200, text="/* big bundle, no client id */")
        )
        self.login = router.post(f"{API}/auth/login/").mock(
            return_value=httpx.Response(
                200,
                json=fixture_json("login.json"),
                headers=[
                    (
                        "set-cookie",
                        f"sessionid={SESSION}; expires=Sat, 07 Nov 2026 16:48:49 GMT; "
                        "HttpOnly; Max-Age=1209600; Path=/; SameSite=Lax; Secure",
                    ),
                    ("set-cookie", f"csrftoken={CSRF}; Path=/; SameSite=Lax; Secure"),
                ],
            )
        )
        self.authorize = router.get(f"{API}/auth/o/authorize/").mock(side_effect=self._authorize)
        self.token = router.post(f"{API}/auth/o/token/").mock(side_effect=self.tokens)
        self.account = router.get(f"{API}/my/account/").mock(
            return_value=httpx.Response(200, json=fixture_json("account.json"))
        )
        self.valid_client_ids = {CLIENT_ID}

    def _authorize(self, request: httpx.Request) -> httpx.Response:
        if request.url.params.get("client_id") not in self.valid_client_ids:
            return httpx.Response(
                200,
                text="<html><body><h1>Error</h1><p>invalid_request: Invalid client_id "
                "parameter value.</p></body></html>",
            )
        if f"sessionid={SESSION}" not in request.headers.get("cookie", ""):
            # What the live site does without a session: back to the login page.
            return httpx.Response(
                302, headers={"Location": "/v4/auth/login/?next=/v4/auth/o/authorize/"}
            )
        return httpx.Response(302, headers={"Location": f"/v4/auth/o/post-message/?code={CODE}"})


@pytest.fixture
async def http() -> AsyncIterator[JarlessHttp]:
    client = JarlessHttp()
    yield client
    await client.aclose()


@pytest.fixture
def router() -> respx.MockRouter:
    with respx.mock(assert_all_called=False) as mock:
        yield mock


@pytest.fixture
def beatport(router: respx.MockRouter) -> Beatport:
    return Beatport(router)


def make_auth(
    http: Any,
    *,
    clock: FakeClock | None = None,
    secrets: MemorySecrets | None = None,
    cache: MemoryCache | None = None,
    **kw: Any,
) -> BeatportAuth:
    clock = clock or FakeClock()
    return BeatportAuth(
        secrets if secrets is not None else MemorySecrets(),
        http,
        clock=clock,
        log=LOG,
        cache=cache if cache is not None else MemoryCache(clock),
        **kw,
    )


def calls_of(route: respx.Route) -> int:
    return route.call_count


# --------------------------------------------------------------------------------------
# The password flow
# --------------------------------------------------------------------------------------


async def test_password_flow_end_to_end(
    http: JarlessHttp,
    router: respx.MockRouter,
    beatport: Beatport,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    clock = FakeClock()
    cache = MemoryCache(clock)
    secrets = MemorySecrets({"username": USERNAME, "password": PASSWORD})
    auth = make_auth(http, clock=clock, secrets=secrets, cache=cache)

    assert await auth.access_token() == FIXTURE_ACCESS

    # 1. client id scraped from the docs page: scripts in page order, stopping at the match
    assert calls_of(beatport.docs) == 1
    assert calls_of(beatport.vendor_js) == 1
    assert calls_of(beatport.config_js) == 1
    assert calls_of(beatport.bundle_js) == 0
    assert await cache.get(CLIENT_ID_CACHE_KEY) == CLIENT_ID

    # 2. login with JSON username/password
    login = beatport.login.calls.last.request
    assert json.loads(login.content) == {"username": USERNAME, "password": PASSWORD}

    # 3. authorize with the session cookie, not following the redirect
    authorize = beatport.authorize.calls.last.request
    assert dict(authorize.url.params) == {
        "response_type": "code",
        "client_id": CLIENT_ID,
        "redirect_uri": REDIRECT_URI,
    }
    assert f"sessionid={SESSION}" in authorize.headers["cookie"]
    assert f"csrftoken={CSRF}" in authorize.headers["cookie"]
    assert calls_of(beatport.authorize) == 1

    # 4. code exchange, form-encoded so the single-use code stays out of the URL
    (exchange,) = beatport.tokens.exchanges
    assert parse_qs(exchange.content.decode()) == {
        "code": [CODE],
        "grant_type": ["authorization_code"],
        "redirect_uri": [REDIRECT_URI],
        "client_id": [CLIENT_ID],
    }
    assert exchange.url.params == httpx.QueryParams()
    assert exchange.headers["content-type"] == "application/x-www-form-urlencoded"
    assert f"sessionid={SESSION}" in exchange.headers["cookie"]

    # The token is stored with an absolute expiry.
    stored = json.loads(secrets.values["token"])
    assert stored == {
        "access_token": FIXTURE_ACCESS,
        "refresh_token": FIXTURE_REFRESH,
        "expires_at": clock.time() + 36000,
        "scope": "app:docs user:dj",
        "token_type": "Bearer",
    }

    # A second call needs no network.
    before = len(router.calls)
    assert before == 6  # docs page, 2 scripts, login, authorize, token
    assert await auth.access_token() == FIXTURE_ACCESS
    assert len(router.calls) == before
    assert await auth.status() == (True, None)
    assert_no_secrets(caplog.text)
    assert "logged in to Beatport" in caplog.text


async def test_cached_or_configured_client_id_skips_the_docs_page(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    cache = MemoryCache(clock)
    await cache.set(CLIENT_ID_CACHE_KEY, CLIENT_ID)
    auth = make_auth(http, clock=clock, cache=cache)
    assert await auth.login_with_password(USERNAME, PASSWORD)
    assert calls_of(beatport.docs) == 0

    configured = make_auth(http, client_id=f"  {CLIENT_ID} ")
    assert await configured.client_id() == CLIENT_ID
    assert calls_of(beatport.docs) == 0


async def test_stale_cached_client_id_is_scraped_again(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    cache = MemoryCache(clock)
    await cache.set(CLIENT_ID_CACHE_KEY, "rotated-away-client-id")
    auth = make_auth(http, clock=clock, cache=cache)

    token = await auth.login_with_password(USERNAME, PASSWORD)

    assert token.access_token == FIXTURE_ACCESS
    assert calls_of(beatport.authorize) == 2
    assert calls_of(beatport.docs) == 1
    assert await cache.get(CLIENT_ID_CACHE_KEY) == CLIENT_ID


async def test_configured_client_id_rejected_is_reported(
    http: JarlessHttp, beatport: Beatport
) -> None:
    # beets-beatport4 test_auth_invalid_request: the authorize page says invalid_request.
    auth = make_auth(http, client_id="bad-configured-id")
    with pytest.raises(AuthExpired, match="invalid_request: Invalid client_id"):
        await auth.login_with_password(USERNAME, PASSWORD)
    assert calls_of(beatport.authorize) == 1
    assert calls_of(beatport.docs) == 0


@pytest.mark.parametrize(
    ("response", "match"),
    [
        # beets-beatport4 test_auth_login_failure: 200 without the account fields
        (httpx.Response(200, json={"error": "Invalid credentials"}), "Invalid credentials"),
        (
            httpx.Response(
                400, json={"non_field_errors": ["Unable to log in with provided credentials."]}
            ),
            "Unable to log in with provided credentials",
        ),
        (httpx.Response(401, json={"detail": "nope"}), "rejected the login"),
        (httpx.Response(403, text="captcha required"), "pasted-token"),
        (httpx.Response(200, text="<html>maintenance</html>"), "Beatport login failed"),
    ],
)
async def test_rejected_login_raises_auth_expired(
    http: JarlessHttp,
    beatport: Beatport,
    response: httpx.Response,
    match: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    beatport.login.mock(return_value=response)
    auth = make_auth(http, client_id=CLIENT_ID)
    with pytest.raises(AuthExpired, match=match) as info:
        await auth.login_with_password(USERNAME, PASSWORD)
    assert calls_of(beatport.authorize) == 0
    assert_no_secrets(str(info.value), caplog.text)


async def test_login_server_error_is_provider_unavailable(
    http: JarlessHttp, beatport: Beatport
) -> None:
    beatport.login.mock(return_value=httpx.Response(503))
    auth = make_auth(http, client_id=CLIENT_ID)
    with pytest.raises(ProviderUnavailable):
        await auth.login_with_password(USERNAME, PASSWORD)


@pytest.mark.parametrize(
    ("authorize", "match"),
    [
        (
            httpx.Response(302, headers={"Location": "/v4/auth/login/?next=/v4/auth/o/authorize/"}),
            "login session not accepted",
        ),
        (httpx.Response(200, text="<html>consent?</html>"), "missing Location header; status=200"),
        (
            httpx.Response(302, headers={"Location": f"{REDIRECT_URI}?error=access_denied"}),
            "Beatport OAuth error: access_denied",
        ),
    ],
)
async def test_authorize_without_a_code_raises_auth_expired(
    http: JarlessHttp, beatport: Beatport, authorize: httpx.Response, match: str
) -> None:
    beatport.authorize.mock(side_effect=None, return_value=authorize)
    auth = make_auth(http, client_id=CLIENT_ID)
    with pytest.raises(AuthExpired, match=match):
        await auth.login_with_password(USERNAME, PASSWORD)
    assert beatport.tokens.exchanges == []


async def test_absolute_redirect_location_and_followed_redirects_work(
    http: JarlessHttp, beatport: Beatport
) -> None:
    beatport.authorize.mock(
        side_effect=None,
        return_value=httpx.Response(302, headers={"Location": f"{REDIRECT_URI}?code={CODE}"}),
    )
    auth = make_auth(http, client_id=CLIENT_ID)
    assert (await auth.login_with_password(USERNAME, PASSWORD)).access_token == FIXTURE_ACCESS


async def test_code_exchange_falls_back_to_the_query_string(
    http: JarlessHttp, beatport: Beatport
) -> None:
    # beets-beatport4 and the docs frontend send the parameters in the query string.
    beatport.tokens.body_ignored = True
    auth = make_auth(http, client_id=CLIENT_ID)
    assert (await auth.login_with_password(USERNAME, PASSWORD)).access_token == FIXTURE_ACCESS
    assert beatport.token.call_count == 2
    (exchange,) = beatport.tokens.exchanges
    assert dict(exchange.url.params) == {
        "code": CODE,
        "grant_type": "authorization_code",
        "redirect_uri": REDIRECT_URI,
        "client_id": CLIENT_ID,
    }
    assert exchange.headers["content-type"] == "application/x-www-form-urlencoded"
    assert exchange.content == b""


class FollowingHttp(JarlessHttp):
    """An HTTP layer that follows redirects whatever the caller asks."""

    async def request(self, method: str, url: str, **kw: Any) -> httpx.Response:
        kw["follow_redirects"] = True
        return await super().request(method, url, **kw)


async def test_code_is_found_when_the_http_layer_follows_the_redirect(
    router: respx.MockRouter, beatport: Beatport
) -> None:
    landing = router.get(f"{API}/auth/o/post-message/").mock(
        return_value=httpx.Response(200, text="<html><script>postMessage(...)</script></html>")
    )
    http = FollowingHttp()
    try:
        auth = make_auth(http, client_id=CLIENT_ID)
        token = await auth.login_with_password(USERNAME, PASSWORD)
    finally:
        await http.aclose()
    assert token.access_token == FIXTURE_ACCESS
    assert landing.call_count == 1
    assert len(beatport.tokens.exchanges) == 1


async def test_rejected_code_exchange(http: JarlessHttp, beatport: Beatport) -> None:
    beatport.tokens.code_response = lambda: httpx.Response(400, json={"error": "invalid_grant"})
    auth = make_auth(http, client_id=CLIENT_ID)
    with pytest.raises(AuthExpired, match="invalid_grant"):
        await auth.login_with_password(USERNAME, PASSWORD)


async def test_garbage_token_response_is_provider_unavailable(
    http: JarlessHttp, beatport: Beatport
) -> None:
    beatport.tokens.code_response = lambda: httpx.Response(200, json={"token": "?"})
    auth = make_auth(http, client_id=CLIENT_ID)
    with pytest.raises(ProviderUnavailable, match="access_token is missing"):
        await auth.login_with_password(USERNAME, PASSWORD)


# --------------------------------------------------------------------------------------
# Client id scraping
# --------------------------------------------------------------------------------------


async def test_fetch_client_id_skips_failing_scripts(router: respx.MockRouter) -> None:
    router.get(f"{API}/docs/").mock(
        return_value=httpx.Response(200, text=fixture_text("docs_page.html"))
    )
    router.get(f"{STATIC}/0a1b2c3d4e5f60718293.js").mock(return_value=httpx.Response(404))
    router.get(f"{STATIC}/97c81abf388d4876dadb.js").mock(side_effect=httpx.ConnectError("boom"))
    router.get(f"{STATIC}/cf97cb38488437dfc387.js").mock(
        return_value=httpx.Response(200, text='var x = {API_CLIENT_ID: "from-the-bundle"};')
    )
    http = PassthroughHttp()
    try:
        assert await fetch_client_id(http) == "from-the-bundle"
    finally:
        await http.aclose()


async def test_fetch_client_id_without_scripts_fails(router: respx.MockRouter) -> None:
    # beets-beatport4 test_raises_when_no_client_id_found
    router.get(f"{API}/docs/").mock(
        return_value=httpx.Response(200, text="<html><body>no scripts</body></html>")
    )
    http = PassthroughHttp()
    try:
        with pytest.raises(ProviderUnavailable, match="could not find API_CLIENT_ID"):
            await fetch_client_id(http)
    finally:
        await http.aclose()


async def test_fetch_client_id_docs_page_down(router: respx.MockRouter) -> None:
    router.get(f"{API}/docs/").mock(return_value=httpx.Response(404))
    http = PassthroughHttp()
    try:
        with pytest.raises(ProviderUnavailable, match="HTTP 404"):
            await fetch_client_id(http)
    finally:
        await http.aclose()


def test_script_urls_resolve_relative_and_absolute_sources() -> None:
    html = (
        "<script src=\"/static/a.js\"></script><script src='https://cdn.example/b.js?v=2'>"
        "</script><script>inline()</script><script src=/static/c.js></script>"
        '<img src="/static/not-a-script.js"><script src="/static/a.js"></script>'
        '<script type="module" src="style.css"></script>'
    )
    assert script_urls(html) == [
        "https://api.beatport.com/static/a.js",
        "https://cdn.example/b.js?v=2",
        "https://api.beatport.com/static/c.js",
    ]


# --------------------------------------------------------------------------------------
# Refresh
# --------------------------------------------------------------------------------------


async def test_refresh_starts_about_60_s_before_expiry(
    http: JarlessHttp, beatport: Beatport, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=65)})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    assert await auth.access_token() == "A1"  # 65 s left: no refresh yet
    assert beatport.tokens.refreshes == []

    clock.advance(10)  # 55 s left: inside the margin
    assert await auth.access_token() == "A1"  # still valid, answered at once
    await auth.wait_idle()

    (refresh,) = beatport.tokens.refreshes
    assert parse_qs(refresh.content.decode()) == {
        "grant_type": ["refresh_token"],
        "refresh_token": ["R1"],
        "client_id": [CLIENT_ID],
    }
    assert refresh.headers["authorization"] == "Bearer A1"  # as Beatport's docs frontend does
    assert refresh.headers["content-type"] == "application/x-www-form-urlencoded"
    assert refresh.url.params == httpx.QueryParams()  # the refresh token stays out of the URL
    assert await auth.access_token() == "A2"
    stored = json.loads(secrets.values["token"])
    assert stored["access_token"] == "A2"
    assert stored["refresh_token"] == "R2"
    assert stored["expires_at"] == clock.time() + 36000
    assert beatport.login.call_count == 0
    assert "A2" not in caplog.text and "R2" not in caplog.text and "R1" not in caplog.text


async def test_expired_token_waits_for_the_refresh(http: JarlessHttp, beatport: Beatport) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    assert await auth.access_token() == "A2"
    assert len(beatport.tokens.refreshes) == 1


async def test_refresh_without_rotation_keeps_the_refresh_token(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    beatport.tokens.refresh_response = lambda: httpx.Response(
        200, json={"access_token": "A2", "expires_in": 600}
    )
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    assert await auth.access_token() == "A2"
    assert json.loads(secrets.values["token"])["refresh_token"] == "R1"


async def test_refresh_scrapes_the_client_id_when_needed(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    auth = make_auth(http, clock=clock, secrets=secrets)
    assert await auth.access_token() == "A2"
    assert calls_of(beatport.docs) == 1
    assert parse_qs(beatport.tokens.refreshes[0].content.decode())["client_id"] == [CLIENT_ID]


@pytest.mark.parametrize(
    "rejection",
    [
        httpx.Response(400, json={"error": "invalid_grant"}),
        httpx.Response(401, json={"error": "invalid_client"}),
    ],
)
async def test_refresh_failure_falls_back_to_password_login(
    http: JarlessHttp, beatport: Beatport, rejection: httpx.Response
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets(
        {"token": stored_token(clock, expires_in=-5), "username": USERNAME, "password": PASSWORD}
    )
    beatport.tokens.refresh_response = lambda: rejection
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    assert await auth.access_token() == FIXTURE_ACCESS
    assert len(beatport.tokens.refreshes) == 1
    assert calls_of(beatport.login) == 1
    assert json.loads(secrets.values["token"])["access_token"] == FIXTURE_ACCESS


async def test_refresh_failure_without_credentials_raises_auth_expired(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    beatport.tokens.refresh_response = lambda: httpx.Response(400, json={"error": "invalid_grant"})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    with pytest.raises(AuthExpired, match="refresh token was rejected"):
        await auth.access_token()
    assert calls_of(beatport.login) == 0
    logged_in, reason = await auth.status()
    assert not logged_in
    assert reason is not None and reason.startswith("not logged in")


async def test_pasted_token_mode_never_logs_in_with_a_password(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets(
        {"token": stored_token(clock, expires_in=-5), "username": USERNAME, "password": PASSWORD}
    )
    beatport.tokens.refresh_response = lambda: httpx.Response(400, json={"error": "invalid_grant"})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID, mode="pasted-token")
    with pytest.raises(AuthExpired, match="paste a new one"):
        await auth.access_token()
    assert calls_of(beatport.login) == 0


async def test_unreachable_beatport_during_refresh(http: JarlessHttp, beatport: Beatport) -> None:
    clock = FakeClock()
    secrets = MemorySecrets(
        {"token": stored_token(clock, expires_in=50), "username": USERNAME, "password": PASSWORD}
    )
    beatport.tokens.refresh_response = lambda: httpx.Response(503)
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    # Still valid: the failing background refresh does not affect callers.
    assert await auth.access_token() == "A1"
    await auth.wait_idle()
    assert await auth.access_token() == "A1"
    assert len(beatport.tokens.refreshes) == 1  # backing off, not hammering
    assert await auth.status() == (True, None)

    clock.advance(TRANSIENT_FAILURE_BACKOFF_S + 1)  # 19 s left, backoff over
    assert await auth.access_token() == "A1"
    await auth.wait_idle()
    assert len(beatport.tokens.refreshes) == 2

    clock.advance(30)  # expired now, Beatport still down: no password login either
    with pytest.raises(ProviderUnavailable):
        await auth.access_token()
    with pytest.raises(ProviderUnavailable):  # inside the backoff: fails fast
        await auth.access_token()
    assert len(beatport.tokens.refreshes) == 3
    assert calls_of(beatport.login) == 0


async def test_refresh_without_a_client_id_is_provider_unavailable(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    beatport.docs.mock(return_value=httpx.Response(503))
    auth = make_auth(http, clock=clock, secrets=secrets)
    with pytest.raises(ProviderUnavailable, match="docs page"):
        await auth.access_token()
    assert beatport.tokens.refreshes == []


async def test_rate_limited_refresh(http: JarlessHttp, beatport: Beatport) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    beatport.tokens.refresh_response = lambda: httpx.Response(429, headers={"Retry-After": "120"})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    with pytest.raises(RateLimited) as info:
        await auth.access_token()
    assert info.value.retry_after == 120
    with pytest.raises(RateLimited) as again:
        await auth.access_token()
    assert again.value.retry_after is not None and 0 < again.value.retry_after <= 120
    assert len(beatport.tokens.refreshes) == 1


async def test_concurrent_callers_share_one_refresh(http: JarlessHttp, beatport: Beatport) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    gate = asyncio.Event()

    async def slow_refresh(request: httpx.Request) -> httpx.Response:
        await gate.wait()
        return beatport.tokens(request)

    beatport.token.mock(side_effect=slow_refresh)
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    callers = [asyncio.create_task(auth.access_token()) for _ in range(8)]
    await asyncio.sleep(0.01)
    gate.set()
    assert await asyncio.gather(*callers) == ["A2"] * 8
    assert len(beatport.tokens.refreshes) == 1


async def test_cancelled_caller_does_not_waste_the_refresh(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=-5)})
    gate = asyncio.Event()

    async def slow_refresh(request: httpx.Request) -> httpx.Response:
        await gate.wait()
        return beatport.tokens(request)

    beatport.token.mock(side_effect=slow_refresh)
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    with pytest.raises(TimeoutError):  # an RPC deadline cancels the caller
        await asyncio.wait_for(auth.access_token(), 0.01)
    gate.set()
    await auth.wait_idle()
    assert json.loads(secrets.values["token"])["access_token"] == "A2"
    assert await auth.access_token() == "A2"
    assert len(beatport.tokens.refreshes) == 1


# --------------------------------------------------------------------------------------
# Forced refresh (after a 401) and backoff
# --------------------------------------------------------------------------------------


async def test_forced_refresh_renews_a_rejected_token(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock)})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    assert await auth.access_token() == "A1"
    assert await auth.access_token(force_refresh=True, rejected="A1") == "A2"
    # A caller rejected with the old token gets the new one without another refresh.
    assert await auth.access_token(force_refresh=True, rejected="A1") == "A2"
    assert len(beatport.tokens.refreshes) == 1


async def test_a_401_during_a_background_refresh_joins_it(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=30)})
    gate = asyncio.Event()

    async def slow_refresh(request: httpx.Request) -> httpx.Response:
        await gate.wait()
        return beatport.tokens(request)

    beatport.token.mock(side_effect=slow_refresh)
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    assert await auth.access_token() == "A1"  # inside the margin: background refresh starts
    forced = asyncio.create_task(auth.access_token(force_refresh=True, rejected="A1"))
    await asyncio.sleep(0.01)
    assert not forced.done()  # waits for the running refresh instead of starting another
    gate.set()
    assert await forced == "A2"
    assert len(beatport.tokens.refreshes) == 1


async def test_freshly_issued_token_rejected_is_not_renewed_again(
    http: JarlessHttp, router: respx.MockRouter, beatport: Beatport
) -> None:
    clock = FakeClock()
    auth = make_auth(http, clock=clock, client_id=CLIENT_ID)
    token = await auth.login_with_password(USERNAME, PASSWORD)
    calls = len(router.calls)
    with pytest.raises(AuthExpired, match="freshly issued"):
        await auth.access_token(force_refresh=True, rejected=token.access_token)
    # The refused token is not handed out again, and nothing is retried during the backoff.
    with pytest.raises(AuthExpired, match="freshly issued"):
        await auth.access_token()
    assert len(router.calls) == calls
    assert (await auth.status())[0] is False

    clock.advance(AUTH_FAILURE_BACKOFF_S + 1)  # then its refresh token is tried
    assert await auth.access_token() == "A2"
    assert len(beatport.tokens.refreshes) == 1


async def test_rejected_token_with_a_dead_refresh_token(
    http: JarlessHttp, router: respx.MockRouter, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=3600)})
    beatport.tokens.refresh_response = lambda: httpx.Response(400, json={"error": "invalid_grant"})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    assert await auth.access_token() == "A1"

    with pytest.raises(AuthExpired, match="refresh token was rejected"):
        await auth.access_token(force_refresh=True, rejected="A1")  # after a 401
    logged_in, reason = await auth.status()
    assert not logged_in and reason is not None and "refresh token was rejected" in reason

    # Fails fast from now on: "A1" is not handed out again although it has not expired.
    calls = len(router.calls)
    with pytest.raises(AuthExpired):
        await auth.access_token()
    assert len(router.calls) == calls

    # A token stored later (the CLI) is picked up; the refused one is not reloaded.
    clock.advance(RELOAD_INTERVAL_S + 1)
    with pytest.raises(AuthExpired):
        await auth.access_token()
    secrets.values["token"] = stored_token(clock, access="PASTED", expires_in=7200)
    clock.advance(RELOAD_INTERVAL_S + 1)
    assert await auth.access_token() == "PASTED"
    assert await auth.status() == (True, None)


async def test_rejected_login_backs_off_instead_of_hammering(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"username": USERNAME, "password": "wrong"})
    beatport.login.mock(return_value=httpx.Response(400, json={"detail": "bad credentials"}))
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)

    with pytest.raises(AuthExpired, match="bad credentials"):
        await auth.access_token()
    with pytest.raises(AuthExpired, match="bad credentials"):
        await auth.access_token()
    assert calls_of(beatport.login) == 1
    assert await auth.status() == (
        False,
        "Beatport rejected the username or password (bad credentials)",
    )

    clock.advance(AUTH_FAILURE_BACKOFF_S + 1)
    with pytest.raises(AuthExpired):
        await auth.access_token()
    assert calls_of(beatport.login) == 2


async def test_no_token_and_no_credentials_raise_without_network(router: respx.MockRouter) -> None:
    http = PassthroughHttp()
    try:
        clock = FakeClock()
        auth = make_auth(http, clock=clock)
        assert await auth.status() == (False, "not logged in")
        with pytest.raises(AuthExpired, match="not logged in"):
            await auth.access_token()
        assert len(router.calls) == 0
        logged_in, reason = await auth.status()
        assert not logged_in and reason is not None and reason.startswith("not logged in")
    finally:
        await http.aclose()


async def test_credentials_added_later_are_picked_up(http: JarlessHttp, beatport: Beatport) -> None:
    clock = FakeClock()
    secrets = MemorySecrets()
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    with pytest.raises(AuthExpired):
        await auth.access_token()
    secrets.values.update(username=USERNAME, password=PASSWORD)
    clock.advance(NOT_LOGGED_IN_BACKOFF_S + 1)
    assert await auth.access_token() == FIXTURE_ACCESS


async def test_newer_token_in_the_store_is_picked_up_live(router: respx.MockRouter) -> None:
    http = PassthroughHttp()
    try:
        clock = FakeClock()
        secrets = MemorySecrets({"token": stored_token(clock, refresh=None, expires_in=-5)})
        auth = make_auth(http, clock=clock, secrets=secrets, mode="pasted-token")
        with pytest.raises(AuthExpired):
            await auth.access_token()
        # The CLI stores a freshly pasted token while the hub runs.
        secrets.values["token"] = stored_token(clock, access="PASTED", expires_in=36000)
        clock.advance(max(RELOAD_INTERVAL_S, NOT_LOGGED_IN_BACKOFF_S) + 1)
        assert await auth.access_token() == "PASTED"
        assert len(router.calls) == 0
    finally:
        await http.aclose()


async def test_unreadable_stored_token_is_ignored(
    router: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    http = PassthroughHttp()
    try:
        secrets = MemorySecrets({"token": "{not json"})
        auth = make_auth(http, secrets=secrets)
        with pytest.raises(AuthExpired):
            await auth.access_token()
        assert "unreadable" in caplog.text
    finally:
        await http.aclose()


# --------------------------------------------------------------------------------------
# Pasted tokens
# --------------------------------------------------------------------------------------


async def test_store_pasted_token(
    router: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    http = PassthroughHttp()
    try:
        clock = FakeClock()
        secrets = MemorySecrets()
        auth = make_auth(http, clock=clock, secrets=secrets, mode="pasted-token")
        token = await auth.store_pasted_token("\n " + fixture_text("token.json") + " \n")
        assert token.expires_at == clock.time() + 36000
        assert json.loads(secrets.values["token"])["expires_at"] == clock.time() + 36000
        assert await auth.access_token() == FIXTURE_ACCESS
        assert len(router.calls) == 0
        assert_no_secrets(caplog.text)
    finally:
        await http.aclose()


@pytest.mark.parametrize(
    ("data", "expires_at"),
    [
        ({"access_token": "x", "expires_at": 1_800_000_500.0}, 1_800_000_500.0),
        ({"access_token": "x", "expires_at": 1_800_000_500_000}, 1_800_000_500.0),  # ms
        ({"access_token": "x", "expires_in": "600"}, 1_800_000_600.0),
    ],
)
def test_token_expiry_forms(data: dict[str, Any], expires_at: float) -> None:
    assert token_from_response(data, now=1_800_000_000.0).expires_at == expires_at


@pytest.mark.parametrize(
    "raw",
    [
        "MARKER not json",
        "[]",
        '{"expires_in": 36000, "note": "MARKER"}',
        '{"access_token": "MARKER"}',
        '{"access_token": "", "expires_in": 10}',
        '{"access_token": "MARKER", "expires_in": "soon"}',
        '{"access_token": "MARKER", "expires_in": 10, "token_type": "mac"}',
    ],
)
async def test_unusable_pasted_token_is_rejected_without_echo(raw: str) -> None:
    secrets = MemorySecrets()
    auth = make_auth(object(), secrets=secrets, mode="pasted-token")
    with pytest.raises(AuthExpired) as info:
        await auth.store_pasted_token(raw)
    assert "MARKER" not in str(info.value)
    assert "token" not in secrets.values


def test_token_info_repr_hides_the_secrets() -> None:
    token = TokenInfo(access_token="ACCESS-SECRET", refresh_token="REFRESH-SECRET", expires_at=1.0)
    assert "SECRET" not in repr(token)
    assert "SECRET" not in str(token)


# --------------------------------------------------------------------------------------
# Startup
# --------------------------------------------------------------------------------------


async def test_prepare_logs_in_when_credentials_exist(
    http: JarlessHttp, beatport: Beatport
) -> None:
    secrets = MemorySecrets({"username": USERNAME, "password": PASSWORD})
    auth = make_auth(http, secrets=secrets, client_id=CLIENT_ID)
    assert await auth.status() == (False, "not logged in yet (login pending)")
    await auth.prepare()
    assert await auth.status() == (True, None)
    assert "token" in secrets.values


async def test_prepare_refreshes_a_token_that_expires_soon(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({"token": stored_token(clock, expires_in=300)})
    auth = make_auth(http, clock=clock, secrets=secrets, client_id=CLIENT_ID)
    await auth.prepare()
    assert len(beatport.tokens.refreshes) == 1


async def test_prepare_is_quiet_without_credentials_or_with_a_good_token(
    router: respx.MockRouter,
) -> None:
    http = PassthroughHttp()
    try:
        clock = FakeClock()
        await make_auth(http, clock=clock).prepare()
        good = MemorySecrets({"token": stored_token(clock, expires_in=7200)})
        await make_auth(http, clock=clock, secrets=good).prepare()
        await make_auth(http, clock=clock, mode="pasted-token").prepare()
        assert len(router.calls) == 0
    finally:
        await http.aclose()


async def test_close_cancels_a_running_login(http: JarlessHttp, beatport: Beatport) -> None:
    never = asyncio.Event()

    async def hang(request: httpx.Request) -> httpx.Response:
        await never.wait()
        raise AssertionError("unreachable")

    beatport.login.mock(side_effect=hang)
    secrets = MemorySecrets({"username": USERNAME, "password": PASSWORD})
    auth = make_auth(http, secrets=secrets, client_id=CLIENT_ID)
    waiter = asyncio.create_task(auth.access_token())
    await asyncio.sleep(0.01)
    assert await auth.status() == (False, "logging in")
    await auth.close()
    with pytest.raises(asyncio.CancelledError):
        await waiter


# --------------------------------------------------------------------------------------
# CLI entry
# --------------------------------------------------------------------------------------


async def test_interactive_login_with_password_saves_credentials(
    http: JarlessHttp, beatport: Beatport, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    secrets = MemorySecrets()
    status = await interactive_login(
        secrets, http, username=USERNAME, password=PASSWORD, pasted_json=None
    )
    assert re.match(r"Logged in to Beatport; the access token is valid for (599|600) min", status)
    assert "refreshes automatically" in status
    assert "Saved the username and password" in status
    assert secrets.values["username"] == USERNAME
    assert secrets.values["password"] == PASSWORD
    assert json.loads(secrets.values["token"])["access_token"] == FIXTURE_ACCESS
    assert_no_secrets(status, caplog.text)


async def test_interactive_login_with_stored_credentials(
    http: JarlessHttp, beatport: Beatport
) -> None:
    secrets = MemorySecrets({"username": USERNAME, "password": PASSWORD})
    status = await interactive_login(secrets, http, username=None, password=None, pasted_json=None)
    assert "Saved" not in status
    assert "token" in secrets.values


async def test_interactive_login_saves_only_what_changed(
    http: JarlessHttp, beatport: Beatport
) -> None:
    secrets = MemorySecrets({"username": "old-user", "password": PASSWORD})
    status = await interactive_login(
        secrets, http, username=USERNAME, password=None, pasted_json=None
    )
    assert "Saved the username to the secrets store." in status
    assert secrets.values["username"] == USERNAME
    assert json.loads(beatport.login.calls.last.request.content) == {
        "username": USERNAME,
        "password": PASSWORD,
    }


async def test_interactive_login_rejected_stores_nothing(
    http: JarlessHttp, beatport: Beatport
) -> None:
    beatport.login.mock(return_value=httpx.Response(400, json={"detail": "bad credentials"}))
    secrets = MemorySecrets()
    with pytest.raises(AuthExpired) as info:
        await interactive_login(
            secrets, http, username=USERNAME, password=PASSWORD, pasted_json=None
        )
    assert secrets.values == {}
    assert_no_secrets(str(info.value))


async def test_interactive_login_without_credentials(router: respx.MockRouter) -> None:
    http = PassthroughHttp()
    try:
        with pytest.raises(AuthExpired, match="username/password"):
            await interactive_login(
                MemorySecrets(), http, username=None, password=None, pasted_json=None
            )
    finally:
        await http.aclose()


async def test_interactive_login_pasted_token_is_verified_then_stored(
    http: JarlessHttp, beatport: Beatport
) -> None:
    secrets = MemorySecrets()
    status = await interactive_login(
        secrets, http, username=None, password=None, pasted_json=fixture_text("token.json")
    )
    assert status.startswith("Stored the pasted Beatport token (verified)")
    assert json.loads(secrets.values["token"])["access_token"] == FIXTURE_ACCESS
    request = beatport.account.calls.last.request
    assert request.headers["authorization"] == f"Bearer {FIXTURE_ACCESS}"
    assert_no_secrets(status)


async def test_interactive_login_pasted_token_rejected_keeps_the_old_one(
    http: JarlessHttp, beatport: Beatport
) -> None:
    clock = FakeClock()
    old = stored_token(clock, access="OLD")
    secrets = MemorySecrets({"token": old})
    beatport.account.mock(return_value=httpx.Response(401, json={"detail": "Invalid token."}))
    beatport.tokens.refresh_response = lambda: httpx.Response(400, json={"error": "invalid_grant"})
    with pytest.raises(AuthExpired, match="rejected the pasted token"):
        await interactive_login(
            secrets, http, username=None, password=None, pasted_json=fixture_text("token.json")
        )
    assert secrets.values["token"] == old


async def test_interactive_login_pasted_token_offline_is_stored_unverified(
    http: JarlessHttp, beatport: Beatport
) -> None:
    secrets = MemorySecrets()
    beatport.account.mock(return_value=httpx.Response(503))
    status = await interactive_login(
        secrets, http, username=None, password=None, pasted_json=fixture_text("token.json")
    )
    assert "not verified" in status
    assert "token" in secrets.values


async def test_interactive_login_pasted_garbage(router: respx.MockRouter) -> None:
    http = PassthroughHttp()
    try:
        with pytest.raises(AuthExpired, match="not valid JSON"):
            await interactive_login(
                MemorySecrets(), http, username=None, password=None, pasted_json="oops"
            )
    finally:
        await http.aclose()


# --------------------------------------------------------------------------------------
# Live (opt-in: --live; the account test also needs BEATPORT_USERNAME/BEATPORT_PASSWORD)
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_client_id_scrape() -> None:
    http = PassthroughHttp()  # honours HTTPS_PROXY from the environment
    try:
        client_id = await fetch_client_id(http, timeout_s=30)
    finally:
        await http.aclose()
    assert re.fullmatch(r"[A-Za-z0-9]{20,}", client_id)


@pytest.mark.live
@pytest.mark.skipif(
    not (os.environ.get("BEATPORT_USERNAME") and os.environ.get("BEATPORT_PASSWORD")),
    reason="needs BEATPORT_USERNAME and BEATPORT_PASSWORD",
)
async def test_live_password_login() -> None:
    http = PassthroughHttp()
    try:
        secrets = MemorySecrets(
            {
                "username": os.environ["BEATPORT_USERNAME"],
                "password": os.environ["BEATPORT_PASSWORD"],
            }
        )
        auth = BeatportAuth(secrets, http, log=LOG, timeout_s=30)
        token = await auth.access_token()
        assert token
        assert "token" in secrets.values
    finally:
        await http.aclose()
