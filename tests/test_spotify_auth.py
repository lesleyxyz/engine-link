"""Spotify PKCE login and token handling (hub/providers/spotify/auth.py).

spotipy is real; its HTTP goes to tests.test_spotify_fakes.FakeSpotify, a requests
adapter standing in for accounts.spotify.com and api.spotify.com. The browser login runs
a real loopback listener on 127.0.0.1 (port 0: any free port) and a fake browser that
follows the redirect with urllib.
"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any
from urllib.parse import urlencode, urlsplit

import pytest
import requests

from hub.providers.base import ProviderUnavailable, RateLimited
from hub.providers.spotify import interactive_login, logout
from hub.providers.spotify.auth import (
    DEFAULT_REDIRECT_URI,
    PENDING_SECRET,
    TOKEN_SECRET,
    HubPKCE,
    LoginError,
    LoginExpired,
    NotLoggedIn,
    SecretsTokenCache,
    code_from_redirect,
    make_session,
    parse_token,
    validate_redirect_uri,
)
from tests.fakes import FakeClock, MemorySecrets
from tests.test_spotify_fakes import CLIENT_ID, SCOPE, FakeSpotify, challenge_of

SCOPES = ("user-library-read", "playlist-read-private", "playlist-read-collaborative")


@pytest.fixture
def fake() -> FakeSpotify:
    return FakeSpotify()


def make_auth(
    fake: FakeSpotify, cache: Any, clock: FakeClock, *, scopes: tuple[str, ...] = SCOPES
) -> HubPKCE:
    return HubPKCE(
        CLIENT_ID,
        DEFAULT_REDIRECT_URI,
        scopes=scopes,
        cache_handler=cache,
        session=fake.session(),
        requests_timeout=5,
        now=clock.time,
    )


async def loaded_cache(secrets: MemorySecrets) -> SecretsTokenCache:
    cache = SecretsTokenCache(secrets)
    await cache.load()
    return cache


# --------------------------------------------------------------------------------------
# Validation
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "uri",
    [
        "http://127.0.0.1:8888/callback",
        "http://127.0.0.1/callback",  # dynamic port
        "http://[::1]:9999/cb",
        "https://example.com/spotify/callback",
    ],
)
def test_valid_redirect_uris(uri: str) -> None:
    assert validate_redirect_uri(f"  {uri} ") == uri


@pytest.mark.parametrize(
    ("uri", "match"),
    [
        ("http://localhost:8888/callback", "localhost"),
        ("http://192.168.1.10:8888/callback", "loopback"),
        ("ftp://127.0.0.1/callback", "http"),
        ("127.0.0.1:8888/callback", "http"),
        ("http://127.0.0.1:99999/callback", "port"),
        ("http://127.0.0.1:8888/callback#x", "fragment"),
    ],
)
def test_invalid_redirect_uris(uri: str, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        validate_redirect_uri(uri)


def test_code_from_redirect() -> None:
    url = "http://127.0.0.1:8888/callback?code=abc123&state=s1"
    assert code_from_redirect(url, "s1") == "abc123"
    assert code_from_redirect(f"'{url}'", "s1") == "abc123"  # pasted with quotes
    assert code_from_redirect("code=abc123&state=s1", "s1") == "abc123"
    assert code_from_redirect("AQBnLongBareAuthorizationCode-_", "s1").startswith("AQBn")
    with pytest.raises(LoginError, match="another login"):
        code_from_redirect(url, "s2")
    with pytest.raises(LoginError, match="access_denied"):
        code_from_redirect("http://127.0.0.1:8888/callback?error=access_denied&state=s1", "s1")
    with pytest.raises(LoginError, match="no code"):
        code_from_redirect("http://127.0.0.1:8888/callback?state=s1", "s1")
    with pytest.raises(LoginError, match="another login"):
        code_from_redirect("http://127.0.0.1:8888/callback?code=abc123", "s1")  # no state


def test_make_session_has_no_retries() -> None:
    session = make_session()
    adapter = session.get_adapter("https://api.spotify.com/v1/me")
    assert adapter.max_retries.total == 0  # type: ignore[attr-defined]
    session.close()


# --------------------------------------------------------------------------------------
# Token cache over the secrets store
# --------------------------------------------------------------------------------------


async def test_token_cache_loads_saves_and_flushes(fake: FakeSpotify) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 3600)})
    cache = SecretsTokenCache(secrets)
    assert cache.token is None and not cache.loaded
    assert await cache.load() is True
    assert cache.get_cached_token() == json.loads(secrets.values[TOKEN_SECRET])
    assert await cache.load() is False  # nothing changed

    cache.save_token_to_cache({**cache.get_cached_token(), "access_token": "newer"})  # type: ignore[dict-item]
    assert json.loads(secrets.values[TOKEN_SECRET])["access_token"] == "access-0"
    assert await cache.load() is False  # an unflushed refresh survives a reload
    assert cache.token is not None and cache.token["access_token"] == "newer"
    await cache.flush()
    assert json.loads(secrets.values[TOKEN_SECRET])["access_token"] == "newer"

    # A login or logout elsewhere (the CLI while the hub runs) wins.
    secrets.values[TOKEN_SECRET] = fake.token_json(expires_at=1.0)
    assert await cache.load() is True and cache.token is not None
    del secrets.values[TOKEN_SECRET]
    assert await cache.load() is True and cache.token is None
    secrets.values[TOKEN_SECRET] = "{not json"
    assert await cache.load() is False and cache.unreadable


async def test_token_cache_flush_failure_is_retried(
    fake: FakeSpotify, caplog: pytest.LogCaptureFixture
) -> None:
    class Flaky(MemorySecrets):
        broken = True

        async def set(self, name: str, value: str) -> None:
            if self.broken:
                raise OSError("disk full")
            await super().set(name, value)

    secrets = Flaky({TOKEN_SECRET: fake.token_json(expires_at=1.0)})
    cache = await loaded_cache(secrets)
    cache.save_token_to_cache({**(cache.token or {}), "access_token": "SECRET-ACCESS"})
    await cache.flush()
    assert "SECRET-ACCESS" not in secrets.values[TOKEN_SECRET]
    assert "SECRET-ACCESS" not in caplog.text
    secrets.broken = False
    await cache.flush()
    assert "SECRET-ACCESS" in secrets.values[TOKEN_SECRET]


def test_parse_token_rejects_garbage() -> None:
    assert parse_token(None) is None
    assert parse_token("[]") is None
    assert parse_token('{"access_token": "a"}') is None  # no refresh token
    assert parse_token('{"access_token": "a", "refresh_token": "r"}') is not None


# --------------------------------------------------------------------------------------
# HubPKCE: never interactive, refreshes mapped to typed errors
# --------------------------------------------------------------------------------------


async def test_no_token_is_not_logged_in_never_interactive(
    fake: FakeSpotify, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_input(prompt: str = "") -> str:
        raise AssertionError("must never prompt")

    monkeypatch.setattr("builtins.input", no_input)
    auth = make_auth(fake, await loaded_cache(MemorySecrets()), FakeClock())
    with pytest.raises(NotLoggedIn, match="hub spotify-login"):
        auth.get_access_token()
    with pytest.raises(LoginError):
        auth.get_access_token(code="x")
    assert fake.requests == []


async def test_valid_token_is_used_without_refresh(fake: FakeSpotify) -> None:
    clock = FakeClock()
    cache = await loaded_cache(
        MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 3600)})
    )
    auth = make_auth(fake, cache, clock)
    assert auth.get_access_token() == "access-0"
    assert auth.get_access_token(as_dict=True)["refresh_token"] == "refresh-0"
    assert fake.token_requests == []


async def test_expired_token_is_refreshed_and_rotated(fake: FakeSpotify) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 30)})
    cache = await loaded_cache(secrets)
    auth = make_auth(fake, cache, clock)

    assert auth.get_access_token() == "access-1"  # 30 s left: inside the refresh skew
    assert fake.token_requests == [
        {"grant_type": "refresh_token", "refresh_token": "refresh-0", "client_id": CLIENT_ID}
    ]
    token = cache.token
    assert token is not None
    assert token["refresh_token"] == "refresh-1"
    assert token["expires_at"] == int(clock.time()) + 3600
    assert token["client_id"] == CLIENT_ID
    await cache.flush()
    assert json.loads(secrets.values[TOKEN_SECRET])["refresh_token"] == "refresh-1"


async def test_refresh_without_new_refresh_token_keeps_the_old_one(fake: FakeSpotify) -> None:
    fake.rotate_refresh = False
    clock = FakeClock()
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=0)}))
    auth = make_auth(fake, cache, clock)
    assert auth.get_access_token() == "access-1"
    assert cache.token is not None and cache.token["refresh_token"] == "refresh-0"


async def test_force_refresh(fake: FakeSpotify) -> None:
    clock = FakeClock()
    cache = await loaded_cache(
        MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 3600)})
    )
    auth = make_auth(fake, cache, clock)
    auth.force_refresh()
    assert auth.get_access_token() == "access-1"
    assert auth.get_access_token() == "access-1"  # only once
    assert len(fake.token_requests) == 1


async def test_force_refresh_of_an_already_replaced_token_is_a_no_op(fake: FakeSpotify) -> None:
    clock = FakeClock()
    cache = await loaded_cache(
        MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 3600)})
    )
    auth = make_auth(fake, cache, clock)
    assert auth.get_access_token() == "access-0"
    auth.force_refresh()  # this thread's 401 on access-0
    assert auth.get_access_token() == "access-1"
    auth.force_refresh(rejected="access-0")  # a second, late 401 on the same token
    assert auth.get_access_token() == "access-1"
    assert len(fake.token_requests) == 1


async def test_flush_does_not_overwrite_a_newer_login(fake: FakeSpotify) -> None:
    clock = FakeClock()
    secrets = MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=clock.time() + 3600)})
    cache = await loaded_cache(secrets)
    cache.save_token_to_cache({**(cache.token or {}), "access_token": "refreshed-old"})
    new_login = json.dumps({"access_token": "new-login", "refresh_token": "r-new"})
    secrets.values[TOKEN_SECRET] = new_login  # hub spotify-login while the hub runs
    await cache.flush()
    assert secrets.values[TOKEN_SECRET] == new_login
    assert cache.token is not None and cache.token["access_token"] == "new-login"

    cache.save_token_to_cache({**cache.token, "access_token": "refreshed-again"})
    del secrets.values[TOKEN_SECRET]  # hub spotify-logout
    await cache.flush()
    assert TOKEN_SECRET not in secrets.values and cache.token is None


async def test_revoked_refresh_token_is_login_expired_once(fake: FakeSpotify) -> None:
    clock = FakeClock()
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=0)}))
    fake.refresh_token = "something-else"  # revoked, or expired
    auth = make_auth(fake, cache, clock)
    with pytest.raises(LoginExpired, match=r"expired or was revoked.*hub spotify-login"):
        auth.get_access_token()
    with pytest.raises(LoginExpired):
        auth.get_access_token()
    assert len(fake.token_requests) == 1  # a refused refresh token is not retried


async def test_scope_and_client_id_checks(fake: FakeSpotify) -> None:
    clock = FakeClock()
    narrow = fake.token_json(expires_at=clock.time() + 3600, scope="user-library-read")
    auth = make_auth(fake, await loaded_cache(MemorySecrets({TOKEN_SECRET: narrow})), clock)
    with pytest.raises(LoginExpired, match="playlist-read-collaborative, playlist-read-private"):
        auth.get_access_token()

    other = json.loads(fake.token_json(expires_at=clock.time() + 3600))
    other["client_id"] = "f" * 32
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: json.dumps(other)}))
    with pytest.raises(LoginExpired, match="another client_id"):
        make_auth(fake, cache, clock).get_access_token()


@pytest.mark.parametrize(
    ("status", "body", "headers", "error", "match"),
    [
        (400, {"error": "invalid_client"}, {}, LoginExpired, "client_id"),
        (429, {"error": "too_many"}, {"Retry-After": "17"}, RateLimited, "rate limited"),
        (503, None, {}, ProviderUnavailable, "HTTP 503"),
        (400, {"error": "invalid_request"}, {}, ProviderUnavailable, "invalid_request"),
    ],
)
async def test_refresh_errors_are_typed(
    fake: FakeSpotify,
    status: int,
    body: Any,
    headers: dict[str, str],
    error: type[Exception],
    match: str,
) -> None:
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=0)}))
    fake.token_failures.append((status, body, headers))
    auth = make_auth(fake, cache, FakeClock())
    with pytest.raises(error, match=match) as info:
        auth.get_access_token()
    if isinstance(info.value, RateLimited):
        assert info.value.retry_after == 17.0


async def test_network_error_on_refresh(fake: FakeSpotify) -> None:
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=0)}))
    auth = make_auth(fake, cache, FakeClock())

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise requests.ConnectionError("refresh-0 must not leak")

    auth._session.post = broken  # type: ignore[method-assign]
    with pytest.raises(ProviderUnavailable) as info:
        auth.get_access_token()
    assert "refresh-0" not in str(info.value)


async def test_concurrent_refreshes_are_serialised(fake: FakeSpotify) -> None:
    fake.delays["/api/token"] = 0.1
    cache = await loaded_cache(MemorySecrets({TOKEN_SECRET: fake.token_json(expires_at=0)}))
    auth = make_auth(fake, cache, FakeClock())
    results: list[str] = []
    threads = [
        threading.Thread(target=lambda: results.append(auth.get_access_token())) for _ in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == ["access-1"] * 4
    assert len(fake.token_requests) == 1  # a rotated refresh token is never sent twice


# --------------------------------------------------------------------------------------
# interactive_login: browser
# --------------------------------------------------------------------------------------


def follow(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


class FakeBrowser:
    """Opens the authorize URL like a user who logs in: checks it, then follows Spotify's
    redirect to the hub's loopback listener."""

    def __init__(self, fake: FakeSpotify, *, extra: list[dict[str, str]] | None = None) -> None:
        self.fake = fake
        self.urls: list[str] = []
        self.answers: list[tuple[int, str]] = []
        self.extra = extra or []  # redirects to send before the real one
        self.params: dict[str, str] = {}

    def __call__(self, url: str) -> bool:
        self.urls.append(url)
        self.params = challenge_of(url)
        self.fake.code_challenge = self.params["code_challenge"]
        redirect = self.params["redirect_uri"]
        for query in self.extra:
            self.answers.append(follow(f"{redirect}?{urlencode(query)}"))
        query = {"code": self.fake.code, "state": self.params["state"]}
        self.answers.append(follow(f"{redirect}?{urlencode(query)}"))
        return True


async def browser_login(
    fake: FakeSpotify, secrets: MemorySecrets, browser: Callable[[str], object], **kw: Any
) -> str:
    out: list[str] = []
    kw.setdefault("redirect_uri", "http://127.0.0.1:0/callback")
    status = await interactive_login(
        secrets,
        client_id=CLIENT_ID,
        open_browser=True,
        browser=browser,
        out=out.append,
        requests_session=fake.session(),
        timeout_s=kw.pop("timeout_s", 10.0),
        **kw,
    )
    return status + "\n" + "\n".join(out)


async def test_browser_login_stores_the_token(fake: FakeSpotify) -> None:
    secrets = MemorySecrets()
    browser = FakeBrowser(fake)
    status = await browser_login(fake, secrets, browser)

    assert status.startswith("Logged in to Spotify as Test User.")
    params = browser.params
    assert params["client_id"] == CLIENT_ID
    assert params["response_type"] == "code"
    assert params["code_challenge_method"] == "S256"
    assert params["scope"] == SCOPE
    redirect = urlsplit(params["redirect_uri"])
    assert redirect.hostname == "127.0.0.1" and redirect.port not in (None, 0)
    assert redirect.path == "/callback"
    assert browser.answers == [(200, browser.answers[0][1])]
    assert "You can close this tab" in browser.answers[0][1]

    exchange = fake.token_requests[0]
    assert exchange["grant_type"] == "authorization_code"
    assert exchange["redirect_uri"] == params["redirect_uri"]  # the port actually used
    assert exchange["code"] == fake.code
    token = json.loads(secrets.values[TOKEN_SECRET])
    assert (token["access_token"], token["refresh_token"]) == ("access-1", "refresh-1")
    assert token["client_id"] == CLIENT_ID and token["scope"] == SCOPE
    assert PENDING_SECRET not in secrets.values
    for secret in ("access-1", "refresh-1", exchange["code_verifier"], fake.code):
        assert secret not in status


async def test_browser_login_ignores_foreign_redirects(fake: FakeSpotify) -> None:
    browser = FakeBrowser(fake, extra=[{"code": "stolen", "state": "not-ours"}, {"x": "1"}])
    status = await browser_login(fake, MemorySecrets(), browser)
    assert "Logged in" in status
    assert [code for code, _ in browser.answers] == [400, 400, 200]
    assert [r["code"] for r in fake.token_requests] == [fake.code]


async def test_browser_login_wrong_path_is_404(fake: FakeSpotify) -> None:
    seen: list[tuple[int, str]] = []

    def browser(url: str) -> bool:
        params = challenge_of(url)
        parts = urlsplit(params["redirect_uri"])
        seen.append(follow(f"http://127.0.0.1:{parts.port}/favicon.ico"))
        fake.code_challenge = params["code_challenge"]
        follow(f"{params['redirect_uri']}?code={fake.code}&state={params['state']}")
        return True

    assert "Logged in" in await browser_login(fake, MemorySecrets(), browser)
    assert seen[0][0] == 404


async def test_browser_login_denied(fake: FakeSpotify) -> None:
    def browser(url: str) -> bool:
        params = challenge_of(url)
        follow(f"{params['redirect_uri']}?error=access_denied&state={params['state']}")
        return True

    secrets = MemorySecrets()
    with pytest.raises(LoginError, match="access_denied"):
        await browser_login(fake, secrets, browser)
    assert TOKEN_SECRET not in secrets.values and fake.token_requests == []


async def test_browser_login_times_out(fake: FakeSpotify) -> None:
    with pytest.raises(LoginError, match="no answer from Spotify"):
        await browser_login(fake, MemorySecrets(), lambda url: False, timeout_s=0.3)


async def test_browser_login_port_in_use(fake: FakeSpotify) -> None:
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    port = blocker.getsockname()[1]
    try:
        with pytest.raises(LoginError, match="cannot listen"):
            await browser_login(
                fake,
                MemorySecrets(),
                FakeBrowser(fake),
                redirect_uri=f"http://127.0.0.1:{port}/callback",
            )
    finally:
        blocker.close()


async def test_browser_login_needs_a_loopback_redirect(fake: FakeSpotify) -> None:
    with pytest.raises(LoginError, match="loopback"):
        await browser_login(
            fake, MemorySecrets(), FakeBrowser(fake), redirect_uri="https://example.com/cb"
        )


async def test_browser_login_refused_code(fake: FakeSpotify) -> None:
    fake.token_failures.append(
        (400, {"error": "invalid_grant", "error_description": "Invalid redirect URI"}, {})
    )
    with pytest.raises(LoginError, match="Redirect URIs"):
        await browser_login(fake, MemorySecrets(), FakeBrowser(fake))


async def test_browser_login_warns_about_development_mode_403(fake: FakeSpotify) -> None:
    fake.failures["/v1/me"] = [(403, {"error": {"status": 403, "message": "Forbidden"}}, {})]
    status = await browser_login(fake, MemorySecrets(), FakeBrowser(fake))
    assert status.startswith("Logged in to Spotify.")
    assert "Premium" in status and "User Management" in status


async def test_login_client_id_from_the_secret_or_missing(fake: FakeSpotify) -> None:
    with pytest.raises(LoginError, match="client_id"):
        await interactive_login(MemorySecrets(), client_id=None, open_browser=True)
    secrets = MemorySecrets({"client_id": CLIENT_ID})
    status = await interactive_login(
        secrets,
        client_id=None,
        redirect_uri="http://127.0.0.1:0/callback",
        open_browser=True,
        browser=FakeBrowser(fake),
        out=lambda text: None,
        requests_session=fake.session(),
    )
    assert "Logged in" in status and TOKEN_SECRET in secrets.values
    with pytest.raises(LoginError, match="localhost"):
        await interactive_login(
            secrets, client_id=CLIENT_ID, redirect_uri="http://localhost:8888/cb", open_browser=True
        )


# --------------------------------------------------------------------------------------
# interactive_login: headless (paste)
# --------------------------------------------------------------------------------------


def redirected_url(
    printed: str, code: str, *, state: str | None = None
) -> tuple[str, dict[str, str]]:
    url = next(
        line for line in printed.splitlines() if line.startswith("https://accounts.spotify.com/")
    )
    params = challenge_of(url)
    query = {"code": code, "state": state or params["state"]}
    return f"{params['redirect_uri']}?{urlencode(query)}", params


async def test_headless_login_with_prompt(fake: FakeSpotify) -> None:
    secrets = MemorySecrets()
    printed: list[str] = []

    def prompt(text: str) -> str:
        url, params = redirected_url("\n".join(printed), fake.code)
        fake.code_challenge = params["code_challenge"]
        assert params["redirect_uri"] == DEFAULT_REDIRECT_URI  # printed as configured
        return url

    status = await interactive_login(
        secrets,
        client_id=CLIENT_ID,
        open_browser=False,
        out=printed.append,
        prompt=prompt,
        requests_session=fake.session(),
    )
    assert status.startswith("Logged in to Spotify as Test User")
    assert json.loads(secrets.values[TOKEN_SECRET])["refresh_token"] == "refresh-1"
    assert PENDING_SECRET not in secrets.values
    assert fake.token_requests[0]["redirect_uri"] == DEFAULT_REDIRECT_URI


async def test_headless_login_in_two_steps(fake: FakeSpotify) -> None:
    clock = FakeClock()
    secrets = MemorySecrets()
    printed: list[str] = []
    status = await interactive_login(
        secrets,
        client_id=CLIENT_ID,
        open_browser=False,
        out=printed.append,
        prompt=lambda text: "",  # nothing pasted (e.g. stdin closed)
        requests_session=fake.session(),
        now=clock.time,
    )
    assert "--paste-url" in status and TOKEN_SECRET not in secrets.values
    pending = json.loads(secrets.values[PENDING_SECRET])
    assert pending["client_id"] == CLIENT_ID and pending["verifier"]
    for secret in (pending["verifier"],):
        assert secret not in "\n".join(printed)

    url, params = redirected_url("\n".join(printed), fake.code)
    fake.code_challenge = params["code_challenge"]
    wrong, _ = redirected_url("\n".join(printed), fake.code, state="other")
    with pytest.raises(LoginError, match="another login"):
        await interactive_login(
            secrets,
            client_id=None,
            open_browser=False,
            paste_url=wrong,
            requests_session=fake.session(),
            now=clock.time,
        )
    clock.advance(600)
    status = await interactive_login(
        secrets,
        client_id=None,
        open_browser=False,
        paste_url=url,
        requests_session=fake.session(),
        now=clock.time,
    )
    assert "Logged in" in status
    assert json.loads(secrets.values[TOKEN_SECRET])["access_token"] == "access-1"
    assert PENDING_SECRET not in secrets.values


async def test_paste_without_or_with_stale_pending_login(fake: FakeSpotify) -> None:
    clock = FakeClock()
    secrets = MemorySecrets()
    with pytest.raises(LoginError, match="no Spotify login is waiting"):
        await interactive_login(
            secrets,
            client_id=CLIENT_ID,
            open_browser=False,
            paste_url="http://x/?code=a",
            requests_session=fake.session(),
        )
    printed: list[str] = []
    await interactive_login(
        secrets,
        client_id=CLIENT_ID,
        open_browser=False,
        out=printed.append,
        prompt=lambda text: "",
        requests_session=fake.session(),
        now=clock.time,
    )
    url, _ = redirected_url("\n".join(printed), fake.code)
    clock.advance(3601)
    with pytest.raises(LoginError, match="over an hour ago"):
        await interactive_login(
            secrets,
            client_id=CLIENT_ID,
            open_browser=False,
            paste_url=url,
            requests_session=fake.session(),
            now=clock.time,
        )


async def test_prompt_that_never_answers_does_not_hang(fake: FakeSpotify) -> None:
    release = threading.Event()

    def stuck(text: str) -> str:
        release.wait(5)
        return ""

    try:
        status = await asyncio.wait_for(
            interactive_login(
                MemorySecrets(),
                client_id=CLIENT_ID,
                open_browser=False,
                out=lambda t: None,
                prompt=stuck,
                timeout_s=0.2,
                requests_session=fake.session(),
            ),
            5,
        )
    finally:
        release.set()
    assert "not finished" in status


async def test_logout() -> None:
    secrets = MemorySecrets({TOKEN_SECRET: "{}", PENDING_SECRET: "{}", "client_id": CLIENT_ID})
    assert "Logged out" in await logout(secrets)
    assert secrets.values == {"client_id": CLIENT_ID}
    assert "nothing to remove" in await logout(secrets)
