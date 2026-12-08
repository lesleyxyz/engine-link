"""Spotify login for the official Web API: Authorization Code with PKCE through spotipy.

The user registers their own Spotify developer app (no client secret is needed with PKCE)
and logs in once with ``hub spotify-login``, which calls ``interactive_login``:

- Browser: a one-shot HTTP listener on the loopback redirect URI (default
  ``http://127.0.0.1:8888/callback``) catches Spotify's redirect, with a timeout. Spotify
  only accepts loopback IP literals for http redirect URIs, never ``localhost``; a URI
  without a port (or with port 0) gets a free port, which Spotify allows for loopback IPs.
- Headless (``open_browser=False``): the authorize URL is printed, the user opens it on any
  device and pastes the URL the browser was redirected to (that page itself may fail to
  load). The PKCE verifier waits in the secret ``login_pending`` (an hour at most), so the
  pasted URL can also come from a second run (``paste_url=...``).

Tokens: spotipy's token dict plus ``client_id``, JSON in the secret ``token`` of the
provider's ``SecretsView`` (``spotify.token`` in the hub's store), never a cache file.
``SecretsTokenCache`` is the spotipy ``CacheHandler`` over it: spotipy runs in worker
threads and reads and writes an in-memory copy; the provider loads it before calls and
persists refreshes after them (``load`` / ``flush``) on the event loop.

``HubPKCE`` is spotipy's ``SpotifyPKCE`` made safe for a server: it never falls back to an
interactive login (no token -> ``NotLoggedIn``), serialises refreshes (PKCE refresh tokens
rotate, so two concurrent refreshes would burn the login), maps the accounts service's
answers to typed errors, and remembers a refused refresh token so it is not retried until
the user logs in again. A revoked or expired refresh token (``invalid_grant``; third-party
summaries of Spotify's 2026 changes report a six-month lifetime from the original login)
surfaces as ``LoginExpired``.

Secrets, tokens, codes and verifiers are never logged; spotipy's own loggers (whose debug
lines carry bearer tokens and request bodies) are capped at CRITICAL.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import re
import secrets as pysecrets
import sys
import threading
import time
import webbrowser
from collections.abc import Callable, Sequence
from html import escape
from typing import Any
from urllib.parse import parse_qs, urlsplit, urlunsplit

import requests
from requests.adapters import HTTPAdapter
from spotipy.cache_handler import CacheHandler
from spotipy.oauth2 import SpotifyPKCE

from hub.providers.base import (
    AuthExpired,
    ProviderError,
    ProviderUnavailable,
    RateLimited,
    SecretsView,
)

log = logging.getLogger(__name__)
# Debug lines carry bearer tokens, refresh tokens and PKCE verifiers; error lines repeat
# what the provider maps and logs itself.
logging.getLogger("spotipy").setLevel(logging.CRITICAL)

DEFAULT_REDIRECT_URI = "http://127.0.0.1:8888/callback"
DEFAULT_SCOPES: tuple[str, ...] = (
    "user-library-read",
    "playlist-read-private",
    "playlist-read-collaborative",
)
TOKEN_SECRET = "token"
CLIENT_ID_SECRET = "client_id"
PENDING_SECRET = "login_pending"

ACCOUNTS_TOKEN_URL = SpotifyPKCE.OAUTH_TOKEN_URL
API_ME_URL = "https://api.spotify.com/v1/me"
LOGIN_HINT = "run hub spotify-login"
DASHBOARD_URL = "https://developer.spotify.com/dashboard"

LOGIN_TIMEOUT_S = 300.0
PENDING_MAX_AGE_S = 3600.0
HTTP_TIMEOUT_S = 10.0
TOKEN_EXPIRY_SKEW_S = 60.0  # refresh this long before the access token runs out
CALLBACK_READ_TIMEOUT_S = 10.0
BROWSER_OPEN_TIMEOUT_S = 10.0

LOOPBACK_HOSTS = ("127.0.0.1", "::1")
_CLIENT_ID_RE = re.compile(r"^[0-9A-Za-z]{16,64}$")
_SCOPE_RE = re.compile(r"^[a-z][a-z0-9-]*$")
_BARE_CODE_RE = re.compile(r"^[A-Za-z0-9_\-.~]{16,}$")

NO_CLIENT_ID_HELP = (
    "no Spotify client_id: create an app on "
    f"{DASHBOARD_URL} (Web API, redirect URI {DEFAULT_REDIRECT_URI}) and set "
    "[providers.spotify] client_id or the secret spotify.client_id"
)
EXPIRED_HELP = f"the Spotify login expired or was revoked (refresh token refused): {LOGIN_HINT}"


class LoginError(ProviderError):
    """``interactive_login`` could not complete; the message says what to do."""


class NotLoggedIn(AuthExpired):
    """No stored Spotify login."""


class LoginExpired(AuthExpired):
    """The stored login no longer works (refresh refused, scopes or client id changed)."""


# --------------------------------------------------------------------------------------
# Validation helpers (also used by the config model)
# --------------------------------------------------------------------------------------


def validate_redirect_uri(value: str) -> str:
    """Spotify's rules: https, or http on a loopback IP literal (127.0.0.1 or [::1]);
    ``localhost`` is refused."""
    text = value.strip()
    parts = urlsplit(text)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ValueError("redirect_uri must be an http(s) URL such as " + DEFAULT_REDIRECT_URI)
    try:
        _ = parts.port  # parsed lazily: "http://127.0.0.1:x/" only fails here
    except ValueError as exc:
        raise ValueError(f"redirect_uri has an invalid port ({exc})") from exc
    host = (parts.hostname or "").casefold()
    if host == "localhost":
        raise ValueError(
            "Spotify no longer accepts 'localhost' in redirect URIs: use the loopback IP, "
            "e.g. " + DEFAULT_REDIRECT_URI
        )
    if parts.scheme == "http" and host not in LOOPBACK_HOSTS:
        raise ValueError(
            "an http redirect_uri must use a loopback IP literal (127.0.0.1 or [::1]); "
            "other hosts need https"
        )
    if parts.fragment:
        raise ValueError("redirect_uri must not have a #fragment")
    return text


def validate_client_id(value: str) -> str:
    text = value.strip()
    if not _CLIENT_ID_RE.fullmatch(text):
        raise ValueError(
            "client_id must be the Client ID of your Spotify app (32 letters and digits, "
            f"shown on {DASHBOARD_URL})"
        )
    return text


def normalize_scopes(scopes: Sequence[str]) -> tuple[str, ...]:
    out: list[str] = []
    for scope in scopes:
        name = scope.strip()
        if not _SCOPE_RE.fullmatch(name):
            raise ValueError(f"not a Spotify scope: {scope!r}")
        if name not in out:
            out.append(name)
    if not out:
        raise ValueError("at least one scope is needed")
    return tuple(out)


def make_session() -> requests.Session:
    """A ``requests`` session for spotipy with retries off: spotipy's default urllib3
    ``Retry`` sleeps through 429 ``Retry-After`` windows and 5xx backoffs inside a worker
    thread, long past the registry's timeouts. 429s and 5xx come back as answers and are
    mapped to typed errors instead."""
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=0, pool_connections=4, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


async def resolve_client_id(secrets: SecretsView, configured: str | None) -> str | None:
    """The configured client id, else the secret ``client_id``; None when neither is set
    (or the secret is not a client id)."""
    if configured and configured.strip():
        return configured.strip()
    try:
        stored = await secrets.get(CLIENT_ID_SECRET)
    except Exception:
        log.warning("spotify: cannot read the client_id secret", exc_info=True)
        return None
    if not stored or not stored.strip():
        return None
    try:
        return validate_client_id(stored)
    except ValueError:
        log.warning("spotify: the secret spotify.client_id is not a Spotify client id")
        return None


# --------------------------------------------------------------------------------------
# Token cache over the secrets store
# --------------------------------------------------------------------------------------


def parse_token(raw: str | None) -> dict[str, Any] | None:
    """A stored token dict, or None when absent or unusable."""
    if not raw or not raw.strip():
        return None
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(data, dict):
        return None
    if not isinstance(data.get("access_token"), str) or not isinstance(
        data.get("refresh_token"), str
    ):
        return None
    return data


class SecretsTokenCache(CacheHandler):
    """spotipy ``CacheHandler`` backed by a ``SecretsView`` secret (JSON).

    spotipy calls ``get_cached_token`` / ``save_token_to_cache`` from worker threads; those
    only touch memory. ``load`` and ``flush`` run on the event loop around the calls:
    ``load`` adopts a token written by someone else (``hub spotify-login`` while the hub
    runs, or a logout), ``flush`` persists a refreshed one.
    """

    def __init__(self, secrets: SecretsView, name: str = TOKEN_SECRET) -> None:
        self._secrets = secrets
        self._name = name
        self._lock = threading.Lock()
        self._token: dict[str, Any] | None = None
        self._stored: str | None = None  # the raw value last read from or written to secrets
        self._dirty = False
        self._loaded = False
        self.unreadable = False  # a value is stored but it is not a token

    @property
    def loaded(self) -> bool:
        return self._loaded

    @property
    def token(self) -> dict[str, Any] | None:
        with self._lock:
            return dict(self._token) if self._token is not None else None

    async def load(self) -> bool:
        """Re-read the stored token. True when the token in use changed (a login, a logout
        or another client's refresh); a refreshed token not yet flushed is kept unless the
        stored value changed meanwhile."""
        try:
            raw = await self._secrets.get(self._name)
        except Exception as exc:
            log.warning("spotify: cannot read the stored token (%s)", type(exc).__name__)
            return False
        raw = raw if raw and raw.strip() else None
        with self._lock:
            first = not self._loaded
            self._loaded = True
            if not first and raw == self._stored:
                return False
            token = parse_token(raw)
            self.unreadable = raw is not None and token is None
            changed = token != self._token
            self._stored = raw
            self._token = token
            self._dirty = False
            return changed

    def get_cached_token(self) -> dict[str, Any] | None:
        with self._lock:
            return dict(self._token) if self._token is not None else None

    def save_token_to_cache(self, token_info: dict[str, Any]) -> None:
        with self._lock:
            self._token = dict(token_info)
            self._dirty = True

    async def flush(self) -> None:
        """Persist a token saved since the last flush. A failure is logged and retried at
        the next flush; the refreshed token keeps working from memory meanwhile."""
        with self._lock:
            if not self._dirty or self._token is None:
                return
            snapshot = dict(self._token)
            expected = self._stored
        raw = json.dumps(snapshot, sort_keys=True)
        try:
            current = await self._secrets.get(self._name)
            current = current if current and current.strip() else None
            if current != expected:
                # A login or logout (or another client) wrote the secret since our load:
                # it wins over our refresh, whose rotated chain belongs to the old login.
                with self._lock:
                    token = parse_token(current)
                    self.unreadable = current is not None and token is None
                    self._stored = current
                    self._token = token
                    self._dirty = False
                return
            await self._secrets.set(self._name, raw)
        except Exception as exc:
            log.warning("spotify: cannot store the refreshed token (%s)", type(exc).__name__)
            return
        with self._lock:
            if self._token == snapshot:
                self._dirty = False
            self._stored = raw

    async def clear(self) -> None:
        await self._secrets.delete(self._name)
        with self._lock:
            self._token = None
            self._stored = None
            self._dirty = False


# --------------------------------------------------------------------------------------
# The auth manager
# --------------------------------------------------------------------------------------


def _fingerprint(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def retry_after(headers: Any) -> float | None:
    value = headers.get("Retry-After") if headers is not None else None
    try:
        seconds = float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
    return seconds if seconds is not None and seconds >= 0 else None


def _oauth_error(resp: requests.Response) -> tuple[str, str]:
    """``(error, error_description)`` of an accounts-service answer (no secrets in them)."""
    try:
        data = resp.json()
    except ValueError:
        return "", ""
    if not isinstance(data, dict):
        return "", ""
    error = data.get("error")
    desc = data.get("error_description")
    return (error if isinstance(error, str) else ""), (desc if isinstance(desc, str) else "")


def _accounts_error(resp: requests.Response, what: str) -> ProviderError:
    status = resp.status_code
    if status == 429:
        return RateLimited(
            retry_after(resp.headers), f"Spotify accounts service rate limited the {what}"
        )
    error, _ = _oauth_error(resp)
    detail = f" ({error})" if error else ""
    return ProviderUnavailable(
        f"Spotify accounts service answered HTTP {status}{detail} to the {what}"
    )


class HubPKCE(SpotifyPKCE):
    """``SpotifyPKCE`` for a server: never interactive, refreshes serialised and mapped to
    typed errors, the clock injectable (tests run on a fake one)."""

    def __init__(
        self,
        client_id: str,
        redirect_uri: str,
        *,
        scopes: Sequence[str],
        cache_handler: CacheHandler,
        session: requests.Session,
        requests_timeout: float,
        now: Callable[[], float] = time.time,
        state: str | None = None,
    ) -> None:
        super().__init__(
            client_id=client_id,
            redirect_uri=redirect_uri,
            state=state,
            scope=list(scopes),
            requests_timeout=requests_timeout,
            requests_session=session,
            open_browser=False,
            cache_handler=cache_handler,
        )
        self._now = now
        self._token_lock = threading.Lock()
        # Access tokens Spotify rejected early (401); refreshed only while still cached, so
        # concurrent 401s on one token cause a single refresh (refresh tokens rotate).
        self._rejected: str | None = None
        self._issued = threading.local()  # the access token each worker thread last used
        self._dead_refresh: str | None = None  # fingerprint of a refused refresh token

    # -- what spotipy.Spotify calls ---------------------------------------------------------

    def get_access_token(  # type: ignore[override]
        self, code: str | None = None, check_cache: bool = True, as_dict: bool = False
    ) -> Any:
        if code is not None:
            raise LoginError("authorization codes go through exchange_code()")
        with self._token_lock:
            info = self.cache_handler.get_cached_token()
            if not info or not isinstance(info.get("access_token"), str):
                raise NotLoggedIn(f"not logged in to Spotify: {LOGIN_HINT}")
            self._check_usable(info)
            rejected = self._rejected is not None and info["access_token"] == self._rejected
            if rejected or self._expired(info):
                info = self._refresh_locked(info)
            self._rejected = None
            self._issued.token = info["access_token"]
            return dict(info) if as_dict else info["access_token"]

    def refresh_access_token(self, refresh_token: str) -> dict[str, Any]:
        with self._token_lock:
            info = self.cache_handler.get_cached_token() or {}
            return self._refresh_locked({**info, "refresh_token": refresh_token})

    def force_refresh(self, rejected: str | None = None) -> None:
        """Refresh before the next call because Spotify rejected an access token early.
        ``rejected`` defaults to the token this thread last used; nothing happens when
        another thread already replaced it."""
        with self._token_lock:
            token = rejected if rejected is not None else getattr(self._issued, "token", None)
            if token is None:
                info = self.cache_handler.get_cached_token() or {}
                token = info.get("access_token") if isinstance(info, dict) else None
            self._rejected = token if isinstance(token, str) else None

    def _add_custom_values_to_token_info(self, token_info: dict[str, Any]) -> dict[str, Any]:
        expires_in = token_info.get("expires_in")
        lifetime = expires_in if isinstance(expires_in, int | float) else 3600
        token_info["expires_at"] = int(self._now() + lifetime)
        token_info["client_id"] = self.client_id
        return token_info

    # -- internals --------------------------------------------------------------------------

    def _check_usable(self, info: dict[str, Any]) -> None:
        owner = info.get("client_id")
        if isinstance(owner, str) and owner and owner != self.client_id:
            raise LoginExpired(
                f"the stored Spotify login was made with another client_id: {LOGIN_HINT}"
            )
        granted = set(str(info.get("scope") or "").split())
        missing = sorted(set((self.scope or "").split()) - granted)
        if missing:
            raise LoginExpired(
                f"the stored Spotify login lacks the scope(s) {', '.join(missing)}: {LOGIN_HINT}"
            )

    def _expired(self, info: dict[str, Any]) -> bool:
        expires_at = info.get("expires_at")
        if not isinstance(expires_at, int | float) or isinstance(expires_at, bool):
            return True
        return expires_at - self._now() < TOKEN_EXPIRY_SKEW_S

    def _post_token(self, payload: dict[str, str]) -> requests.Response:
        try:
            return self._session.post(
                self.OAUTH_TOKEN_URL,
                data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=self.requests_timeout,
            )
        except requests.RequestException as exc:
            raise ProviderUnavailable(
                f"Spotify accounts service unreachable ({type(exc).__name__})"
            ) from None

    def _token_from(self, resp: requests.Response, base: dict[str, Any]) -> dict[str, Any]:
        try:
            data = resp.json()
        except ValueError:
            data = None
        if not isinstance(data, dict) or not isinstance(data.get("access_token"), str):
            raise ProviderUnavailable("Spotify accounts service answered without an access token")
        token = {**base, **data}
        if not isinstance(token.get("refresh_token"), str):
            raise ProviderUnavailable("Spotify accounts service answered without a refresh token")
        return self._add_custom_values_to_token_info(token)

    def _refresh_locked(self, info: dict[str, Any]) -> dict[str, Any]:
        refresh_token = info.get("refresh_token")
        if not isinstance(refresh_token, str) or not refresh_token:
            raise LoginExpired(f"the stored Spotify login has no refresh token: {LOGIN_HINT}")
        fp = _fingerprint(refresh_token)
        if fp == self._dead_refresh:
            raise LoginExpired(EXPIRED_HELP)
        resp = self._post_token(
            {
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": self.client_id,
            }
        )
        if resp.status_code == 200:
            # Spotify may omit refresh_token: the old one then stays valid.
            token = self._token_from(resp, info)
            self.cache_handler.save_token_to_cache(token)
            return token
        error, _ = _oauth_error(resp)
        if resp.status_code in (400, 401) and error == "invalid_grant":
            self._dead_refresh = fp
            raise LoginExpired(EXPIRED_HELP)
        if resp.status_code in (400, 401) and error in ("invalid_client", "unauthorized_client"):
            raise LoginExpired(
                f"Spotify does not accept the client_id ({error}); check it on "
                f"{DASHBOARD_URL}, then {LOGIN_HINT}"
            )
        raise _accounts_error(resp, "token refresh")

    def exchange_code(self, code: str) -> dict[str, Any]:
        """Trade an authorization code for tokens (blocking). Saves and returns them."""
        if not self.code_verifier:
            raise LoginError("no PKCE verifier for this login; start again")
        resp = self._post_token(
            {
                "client_id": self.client_id,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": self.redirect_uri,
                "code_verifier": self.code_verifier,
            }
        )
        if resp.status_code == 200:
            token = self._token_from(resp, {})
            self.cache_handler.save_token_to_cache(token)
            return token
        if resp.status_code in (400, 401, 403):
            error, desc = _oauth_error(resp)
            what = ": ".join(x for x in (error, desc) if x) or f"HTTP {resp.status_code}"
            raise LoginError(
                f"Spotify refused the login ({what}). Check that {self.redirect_uri} is listed "
                "exactly under Redirect URIs in your app's settings, that the client_id is "
                "right, and paste the newest redirected URL (codes work once, for minutes)"
            )
        raise _accounts_error(resp, "login")


class _MemoryCache(CacheHandler):
    def __init__(self) -> None:
        self.token: dict[str, Any] | None = None

    def get_cached_token(self) -> dict[str, Any] | None:
        return self.token

    def save_token_to_cache(self, token_info: dict[str, Any]) -> None:
        self.token = token_info


# --------------------------------------------------------------------------------------
# Interactive login (hub spotify-login)
# --------------------------------------------------------------------------------------


def _stderr(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


def _with_port(uri: str, port: int) -> str:
    parts = urlsplit(uri)
    host = parts.hostname or ""
    netloc = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


def code_from_redirect(text: str, state: str | None) -> str:
    """The authorization code in a redirected URL (or a bare code). Raises ``LoginError``
    for a refusal, a foreign ``state`` or a URL without a code."""
    value = text.strip().strip("'\"<>")
    if "?" not in value and "=" not in value and _BARE_CODE_RE.fullmatch(value):
        return value
    query = urlsplit(value).query if "?" in value else value
    params = {k: v[0] for k, v in parse_qs(query, keep_blank_values=True).items() if v}
    if "error" in params:
        raise LoginError(f"Spotify login was not completed ({params['error'] or 'error'})")
    got_state = params.get("state")
    # A URL must carry our state: a code from another authorize request is refused (CSRF).
    if state is not None and got_state != state:
        raise LoginError(
            "the pasted URL belongs to another login attempt (state mismatch): start again"
        )
    code = params.get("code")
    if not code:
        raise LoginError("no code= in the pasted URL: paste the whole address you were sent to")
    return code


async def _ask(prompt: Callable[[str], str], text: str, timeout_s: float) -> str:
    """Ask on a daemon thread: an unanswered ``input()`` must not keep the process alive
    (asyncio.run waits for its default executor's threads at exit)."""
    loop = asyncio.get_running_loop()
    fut: asyncio.Future[str] = loop.create_future()

    def run() -> None:
        try:
            answer = prompt(text)
        except BaseException as exc:  # EOFError, KeyboardInterrupt
            if not fut.done():
                loop.call_soon_threadsafe(_set_exception, fut, exc)
            return
        loop.call_soon_threadsafe(_set_result, fut, answer)

    threading.Thread(target=run, name="spotify-login-prompt", daemon=True).start()
    try:
        return await asyncio.wait_for(fut, timeout_s)
    except (TimeoutError, EOFError):
        return ""


def _set_result(fut: asyncio.Future[str], value: str) -> None:
    if not fut.done():
        fut.set_result(value)


def _set_exception(fut: asyncio.Future[str], exc: BaseException) -> None:
    if not fut.done():
        fut.set_exception(exc if isinstance(exc, Exception) else EOFError())


_PAGE = (
    "<!doctype html><meta charset=utf-8><title>engine-link hub</title>"
    "<body style='font-family:sans-serif;margin:3em'><h1>{title}</h1><p>{text}</p></body>"
)


class _CallbackServer:
    """Answers Spotify's redirect on the loopback address, once."""

    def __init__(self, path: str, state: str) -> None:
        self.path = path or "/"
        self.state = state
        self.result: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), CALLBACK_READ_TIMEOUT_S)
            for _ in range(200):  # headers, ignored
                header = await asyncio.wait_for(reader.readline(), CALLBACK_READ_TIMEOUT_S)
                if header in (b"\r\n", b"\n", b""):
                    break
            status, title, text = self._answer(line.decode("latin-1").split())
            body = _PAGE.format(title=escape(title), text=escape(text)).encode("utf-8")
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                + body
            )
            await asyncio.wait_for(writer.drain(), CALLBACK_READ_TIMEOUT_S)
        except Exception:  # a broken or idle connection; the login keeps waiting
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    def _answer(self, parts: list[str]) -> tuple[str, str, str]:
        if len(parts) < 2 or parts[0] != "GET":
            return "405 Method Not Allowed", "Not here", "This address only takes Spotify's login."
        target = urlsplit(parts[1])
        if target.path != self.path:
            return "404 Not Found", "Not found", "This address only takes Spotify's login."
        params = {k: v[0] for k, v in parse_qs(target.query, keep_blank_values=True).items()}
        if params.get("state") != self.state:
            # Not ours (a stale tab, another login): keep waiting for the right one.
            return "400 Bad Request", "Unknown login", "This is not the login the hub started."
        if "error" in params:
            if not self.result.done():
                self.result.set_exception(
                    LoginError(f"Spotify login was not completed ({params['error'] or 'error'})")
                )
            return "200 OK", "Login cancelled", "Spotify did not grant access. Close this tab."
        code = params.get("code")
        if not code:
            return "400 Bad Request", "No code", "Spotify sent no authorization code."
        if not self.result.done():
            self.result.set_result(code)
        return "200 OK", "Logged in", "The hub got Spotify's answer. You can close this tab."


def _make_auth(
    client_id: str,
    redirect_uri: str,
    scopes: Sequence[str],
    session: requests.Session,
    http_timeout_s: float,
    now: Callable[[], float],
) -> HubPKCE:
    return HubPKCE(
        client_id,
        redirect_uri,
        scopes=scopes,
        cache_handler=_MemoryCache(),
        session=session,
        requests_timeout=http_timeout_s,
        now=now,
    )


async def _exchange(auth: HubPKCE, code: str, http_timeout_s: float) -> dict[str, Any]:
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(auth.exchange_code, code), http_timeout_s * 2 + 5
        )
    except TimeoutError as exc:
        raise LoginError("the Spotify accounts service did not answer in time") from exc


async def _browser_login(
    *,
    client_id: str,
    redirect_uri: str,
    scopes: Sequence[str],
    session: requests.Session,
    http_timeout_s: float,
    timeout_s: float,
    browser: Callable[[str], object],
    say: Callable[[str], None],
    now: Callable[[], float],
) -> dict[str, Any]:
    parts = urlsplit(redirect_uri)
    host = parts.hostname or ""
    if parts.scheme != "http" or host not in LOOPBACK_HOSTS:
        raise LoginError(
            f"the browser login needs a loopback redirect URI such as {DEFAULT_REDIRECT_URI} "
            f"(configured: {redirect_uri}); log in without the browser instead and paste "
            "the redirected URL"
        )
    port = parts.port or 0
    state = pysecrets.token_urlsafe(16)
    callback = _CallbackServer(parts.path, state)
    try:
        server = await asyncio.start_server(callback.handle, host, port)
    except OSError as exc:
        raise LoginError(
            f"cannot listen on {redirect_uri} for Spotify's answer "
            f"({exc.strerror or type(exc).__name__}); is another login or program using "
            "that port? Change redirect_uri (and the app's Redirect URIs) or paste instead"
        ) from None
    async with server:
        actual = server.sockets[0].getsockname()[1]
        effective = _with_port(redirect_uri, actual) if port == 0 else redirect_uri
        auth = _make_auth(client_id, effective, scopes, session, http_timeout_s, now)
        url = auth.get_authorize_url(state)
        say(
            "Log in to Spotify in your browser and allow access. If no browser opens, visit:"
            f"\n\n{url}\n"
        )
        try:
            await asyncio.wait_for(asyncio.to_thread(browser, url), BROWSER_OPEN_TIMEOUT_S)
        except Exception:  # no browser here: the printed URL still works
            log.debug("spotify login: opening a browser failed", exc_info=True)
        try:
            code = await asyncio.wait_for(asyncio.shield(callback.result), timeout_s)
        except TimeoutError:
            raise LoginError(
                f"no answer from Spotify on {effective} within {timeout_s:.0f} s: "
                "log in again, or paste the redirected URL instead"
            ) from None
    return await _exchange(auth, code, http_timeout_s)


async def _headless_start(
    secrets: SecretsView,
    *,
    client_id: str,
    redirect_uri: str,
    scopes: Sequence[str],
    session: requests.Session,
    http_timeout_s: float,
    say: Callable[[str], None],
    now: Callable[[], float],
) -> tuple[HubPKCE, str]:
    state = pysecrets.token_urlsafe(16)
    auth = _make_auth(client_id, redirect_uri, scopes, session, http_timeout_s, now)
    url = auth.get_authorize_url(state)
    pending = {
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "scopes": list(scopes),
        "state": state,
        "verifier": auth.code_verifier,
        "created_at": now(),
    }
    await secrets.set(PENDING_SECRET, json.dumps(pending, sort_keys=True))
    say(
        "Open this URL in a browser on any device, log in to Spotify and allow access:"
        f"\n\n{url}\n\n"
        f"The browser is then sent to {redirect_uri}?code=... That page may not load (it "
        "points at the device the browser runs on); copy the full address from the "
        "address bar."
    )
    return auth, state


async def _complete_pasted(
    secrets: SecretsView,
    pasted: str,
    *,
    session: requests.Session,
    http_timeout_s: float,
    now: Callable[[], float],
) -> dict[str, Any]:
    pending: Any = None
    with contextlib.suppress(json.JSONDecodeError, TypeError):
        pending = json.loads(await secrets.get(PENDING_SECRET) or "null")
    if not isinstance(pending, dict) or not all(
        isinstance(pending.get(k), str) for k in ("client_id", "redirect_uri", "state", "verifier")
    ):
        raise LoginError(
            "no Spotify login is waiting for a pasted URL: run hub spotify-login without "
            "--paste-url first, open the URL it prints, then paste the redirected address"
        )
    created = pending.get("created_at")
    if not isinstance(created, int | float) or now() - created > PENDING_MAX_AGE_S:
        raise LoginError("the Spotify login was started over an hour ago: start it again")
    code = code_from_redirect(pasted, pending["state"])
    scopes = pending.get("scopes")
    auth = _make_auth(
        pending["client_id"],
        pending["redirect_uri"],
        scopes if isinstance(scopes, list) and scopes else DEFAULT_SCOPES,
        session,
        http_timeout_s,
        now,
    )
    auth.code_verifier = pending["verifier"]
    return await _exchange(auth, code, http_timeout_s)


def _whoami(session: requests.Session, access_token: str, timeout: float) -> tuple[str | None, str]:
    """``(display name or id, warning)`` from ``GET /me``; best effort."""
    try:
        resp = session.get(
            API_ME_URL, headers={"Authorization": f"Bearer {access_token}"}, timeout=timeout
        )
    except requests.RequestException:
        return None, ""
    if resp.status_code == 403:
        return None, (
            " Warning: Spotify answered 403 to GET /me. In Development Mode the app owner "
            "needs an active Premium subscription and your account must be listed under "
            "User Management in the app's settings."
        )
    if resp.status_code != 200:
        return None, ""
    try:
        data = resp.json()
    except ValueError:
        return None, ""
    if not isinstance(data, dict):
        return None, ""
    name = data.get("display_name") or data.get("id")
    return (name if isinstance(name, str) and name.strip() else None), ""


async def interactive_login(
    secrets: SecretsView,
    *,
    client_id: str | None,
    redirect_uri: str = DEFAULT_REDIRECT_URI,
    open_browser: bool,
    paste_url: str | None = None,
    scopes: Sequence[str] = DEFAULT_SCOPES,
    timeout_s: float = LOGIN_TIMEOUT_S,
    out: Callable[[str], None] | None = None,
    prompt: Callable[[str], str] | None = None,
    browser: Callable[[str], object] | None = None,
    requests_session: requests.Session | None = None,
    http_timeout_s: float = HTTP_TIMEOUT_S,
    now: Callable[[], float] = time.time,
) -> str:
    """Log in to Spotify with PKCE and store the token in ``secrets`` (the provider's
    ``SecretsView``, i.e. ``SecretsStore.view("spotify")``). Returns a status line.

    - ``paste_url``: finish a login started earlier without the browser.
    - ``open_browser=True``: open the authorize URL and catch the redirect on the loopback
      ``redirect_uri`` (``timeout_s`` at most).
    - ``open_browser=False``: print the authorize URL (via ``out``, default stderr) and ask
      for the redirected URL (via ``prompt``, default ``input``); with no answer the login
      stays pending for an hour, to be finished with ``paste_url``.

    ``client_id`` None means the secret ``client_id``. Raises ``LoginError`` (a
    ``ProviderError``) with what to do, ``ProviderUnavailable`` / ``RateLimited`` when the
    accounts service fails, ``OSError`` when the token cannot be stored.
    """
    say = out or _stderr
    session = requests_session or make_session()
    try:
        if paste_url is not None:
            token = await _complete_pasted(
                secrets, paste_url, session=session, http_timeout_s=http_timeout_s, now=now
            )
        else:
            cid = await resolve_client_id(secrets, client_id)
            if cid is None:
                raise LoginError(NO_CLIENT_ID_HELP)
            try:
                cid = validate_client_id(cid)
                redirect = validate_redirect_uri(redirect_uri)
                scope_list = normalize_scopes(scopes)
            except ValueError as exc:
                raise LoginError(str(exc)) from None
            if open_browser:
                token = await _browser_login(
                    client_id=cid,
                    redirect_uri=redirect,
                    scopes=scope_list,
                    session=session,
                    http_timeout_s=http_timeout_s,
                    timeout_s=timeout_s,
                    browser=browser or webbrowser.open,
                    say=say,
                    now=now,
                )
            else:
                auth, state = await _headless_start(
                    secrets,
                    client_id=cid,
                    redirect_uri=redirect,
                    scopes=scope_list,
                    session=session,
                    http_timeout_s=http_timeout_s,
                    say=say,
                    now=now,
                )
                answer = await _ask(
                    prompt or input, "Paste the URL you were redirected to: ", timeout_s
                )
                if not answer.strip():
                    return (
                        "Spotify login not finished. Open the URL above, then run "
                        "hub spotify-login --paste-url '<the redirected URL>' within an hour."
                    )
                token = await _exchange(auth, code_from_redirect(answer, state), http_timeout_s)
        await secrets.set(TOKEN_SECRET, json.dumps(token, sort_keys=True))
        with contextlib.suppress(Exception):
            await secrets.delete(PENDING_SECRET)
        name, warning = await asyncio.to_thread(
            _whoami, session, token["access_token"], http_timeout_s
        )
    finally:
        if requests_session is None:
            session.close()
    who = f" as {name}" if name else ""
    return (
        f"Logged in to Spotify{who}. The token is stored in the hub's secrets "
        "(spotify.token); a running hub picks it up within a minute." + warning
    )


async def logout(secrets: SecretsView) -> str:
    """Forget the stored Spotify login (and any half-finished one)."""
    had = bool(await secrets.get(TOKEN_SECRET))
    await secrets.delete(TOKEN_SECRET)
    with contextlib.suppress(Exception):
        await secrets.delete(PENDING_SECRET)
    if not had:
        return "Not logged in to Spotify; nothing to remove."
    return (
        "Logged out of Spotify: the stored token (spotify.token) was removed. To revoke the "
        "app's access on Spotify's side too, use https://www.spotify.com/account/apps/."
    )
