"""Beatport API v4 authorization with the user's own account.

API v4 has no self-serve keys. Port of beets-beatport4
(https://github.com/Samik081/beets-beatport4) at commit
2b4cd07d478336c4bbbba76b97ed525f71a00829 (v1.4.0), ``Beatport4Client._fetch_beatport_client_id``
and ``Beatport4Client._authorize``, which uses the public client id of Beatport's own docs page:

1. ``GET https://api.beatport.com/v4/docs/``, then its ``<script src>`` files in order, until
   one contains ``API_CLIENT_ID: '<id>'``.
2. ``POST /v4/auth/login/`` with JSON ``{"username", "password"}``. Success echoes
   ``username`` and ``email`` and sets the session cookie the next step needs.
3. ``GET /v4/auth/o/authorize/?response_type=code&client_id=..&redirect_uri=..`` with that
   cookie, without following redirects: the ``Location`` header carries ``?code=``.
4. ``POST /v4/auth/o/token/`` with ``code``, ``grant_type=authorization_code``,
   ``redirect_uri`` and ``client_id`` answers ``{"access_token", "refresh_token",
   "expires_in", "scope", "token_type"}``.

One deliberate difference: beets-beatport4 (like the docs frontend) puts step 4's
parameters in the query string, where the single-use code would show up in request logs
(httpx logs every URL at INFO). They are sent form-encoded instead, as Beatport's own docs
("Exchange grant token code for an access token", ``http -f``) show it, and the query
string is only a fallback when Beatport answers ``invalid_request``.

Checked against the live site on 2026-10-24: the docs page still embeds ``API_CLIENT_ID`` in
its first script, the login endpoint takes JSON username/password, and the authorize
endpoint redirects to the login page when no session cookie is sent.

beets-beatport4 logs in again when a token expires. Refreshing is done the way Beatport's
own docs frontend does it (its JS bundle and the "Refreshing the Access Token" docs section):
``POST /v4/auth/o/token/``, form-encoded ``grant_type=refresh_token``, ``refresh_token``,
``client_id``, with the current access token as bearer.

Fallback (``auth = "pasted-token"``): the user logs in on the docs page and pastes the JSON
the browser received from ``/v4/auth/o/token/``.

The token is kept in the secrets store as ``token``: JSON with ``access_token``,
``refresh_token``, ``expires_at`` (epoch seconds), ``scope`` and ``token_type``.

Tokens, authorization codes, cookies, passwords, usernames and e-mail addresses never reach a
log line or an exception message.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re
from collections.abc import Mapping
from http.cookies import CookieError, SimpleCookie
from typing import Any, Literal
from urllib.parse import parse_qs, urljoin, urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field

from hub.core.clock import Clock, SystemClock
from hub.core.text import sanitize
from hub.providers.base import (
    AuthExpired,
    NamespacedCache,
    ProviderError,
    ProviderHttp,
    ProviderUnavailable,
    RateLimited,
    SecretsView,
)

logger = logging.getLogger(__name__)

AuthMode = Literal["password", "pasted-token"]

API_BASE = "https://api.beatport.com/v4"
DOCS_URL = f"{API_BASE}/docs/"
LOGIN_URL = f"{API_BASE}/auth/login/"
AUTHORIZE_URL = f"{API_BASE}/auth/o/authorize/"
TOKEN_URL = f"{API_BASE}/auth/o/token/"
REDIRECT_URI = f"{API_BASE}/auth/o/post-message/"

TOKEN_SECRET = "token"
USERNAME_SECRET = "username"
PASSWORD_SECRET = "password"
CLIENT_ID_CACHE_KEY = "auth:client_id"

REFRESH_MARGIN_S = 60.0  # refresh this long before expiry
STARTUP_REFRESH_MARGIN_S = 600.0  # at startup, refresh a token that expires this soon
CLIENT_ID_TTL_S = 7 * 24 * 3600.0
AUTH_HTTP_TIMEOUT_S = 15.0
RELOAD_INTERVAL_S = 15.0  # re-read the secrets store at most this often without a token
# Backoffs keep a broken login from hammering Beatport (and locking the account).
AUTH_FAILURE_BACKOFF_S = 300.0
TRANSIENT_FAILURE_BACKOFF_S = 30.0
NOT_LOGGED_IN_BACKOFF_S = 15.0
FRESH_TOKEN_S = 30.0  # a token rejected this soon after it was issued is not renewed again
MAX_SCRIPTS = 12

# beets-beatport4 uses r"src=.(.*js)" and r"API_CLIENT_ID: \'(.*)\'"; these match the same
# page but stop at the closing quote, so a minified line cannot leak into the id.
_SCRIPT_SRC_RE = re.compile(r"""<script\b[^>]*?\bsrc\s*=\s*["']?([^"'\s>]+)""", re.IGNORECASE)
_CLIENT_ID_RE = re.compile(r"""\bAPI_CLIENT_ID\s*:\s*['"]([^'"\s]+)['"]""")
_PARAGRAPH_RE = re.compile(r"<p>(.*?)</p>", re.IGNORECASE | re.DOTALL)
_TAG_RE = re.compile(r"<[^>]+>")
_QUERY_RE = re.compile(r"\?[^\s'\"<>]*")
# OAuth errors meaning "the parameters were not read", which a form body could cause.
_PARAMS_NOT_READ = frozenset({"invalid_request", "unsupported_grant_type"})


class _NotLoggedIn(AuthExpired):
    """No token and nothing to log in with. Retried quickly: the user may fix it any time."""


class _ClientRejected(AuthExpired):
    """The authorize step rejected the client id (``invalid_request``)."""


# --------------------------------------------------------------------------------------
# Tokens
# --------------------------------------------------------------------------------------


class TokenInfo(BaseModel):
    """An OAuth token as stored in the secrets store. Secret fields stay out of ``repr``."""

    model_config = ConfigDict(frozen=True)

    access_token: str = Field(repr=False)
    refresh_token: str | None = Field(default=None, repr=False)
    expires_at: float  # epoch seconds
    scope: str | None = None
    token_type: str | None = None

    def to_secret(self) -> str:
        return json.dumps(self.model_dump(), separators=(",", ":"))


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return number if math.isfinite(number) else None


def token_from_response(data: Any, *, now: float) -> TokenInfo:
    """Build a token from a ``/v4/auth/o/token/`` answer, a pasted copy of one, or a stored
    token. ``expires_at`` wins when present, else ``now + expires_in``.

    Raises ``ValueError`` with a message that never contains token material.
    """
    if not isinstance(data, Mapping):
        raise ValueError("expected a JSON object")
    access = data.get("access_token")
    if not isinstance(access, str) or not access.strip():
        raise ValueError("access_token is missing")
    refresh = data.get("refresh_token")
    if not isinstance(refresh, str) or not refresh.strip():
        refresh = None
    expires_at = _number(data.get("expires_at"))
    if expires_at is not None and expires_at > 1e11:
        expires_at /= 1000.0  # a browser-side copy in milliseconds
    if expires_at is None:
        expires_in = _number(data.get("expires_in"))
        if expires_in is None:
            raise ValueError("expires_in is missing")
        expires_at = now + expires_in
    token_type = data.get("token_type")
    if isinstance(token_type, str) and token_type and token_type.lower() != "bearer":
        raise ValueError(f"unsupported token_type {sanitize(token_type, max_len=20)!r}")
    scope = data.get("scope")
    return TokenInfo(
        access_token=access.strip(),
        refresh_token=refresh.strip() if refresh else None,
        expires_at=expires_at,
        scope=scope if isinstance(scope, str) else None,
        token_type=token_type if isinstance(token_type, str) and token_type else None,
    )


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------


def _scrub(text: str) -> str:
    """Make a message safe to log: no URL query strings (they can carry a code)."""
    return _QUERY_RE.sub("?...", sanitize(text, max_len=300))


def _retry_after(resp: httpx.Response) -> float | None:
    value = _number(resp.headers.get("Retry-After"))
    return value if value is not None and value >= 0 else None


def _json_or_none(resp: httpx.Response) -> Any:
    try:
        return resp.json()
    except ValueError:
        return None


def _oauth_error(resp: httpx.Response) -> str | None:
    data = _json_or_none(resp)
    error = data.get("error") if isinstance(data, Mapping) else None
    return error if isinstance(error, str) else None


def _api_error(data: Any) -> str:
    """A short, secret-free description of an error body (never echoes the request)."""
    if isinstance(data, Mapping):
        for key in ("error_description", "error", "detail", "non_field_errors", "message"):
            value = data.get(key)
            if isinstance(value, list):
                value = " ".join(str(v) for v in value if isinstance(v, str))
            if isinstance(value, str) and value.strip():
                return sanitize(value, max_len=120)
    return "no details"


def _session_cookies(resp: httpx.Response) -> str | None:
    """The ``Cookie`` header value for the cookies a response set.

    Forwarded explicitly instead of relying on the shared client's cookie jar, which this
    provider does not own.
    """
    jar: SimpleCookie = SimpleCookie()
    for header in resp.headers.get_list("set-cookie"):
        with contextlib.suppress(CookieError):
            jar.load(header)
    # coded_value: exactly what the server sent, quoting included.
    pairs = [f"{name}={morsel.coded_value}" for name, morsel in jar.items() if morsel.value]
    return "; ".join(pairs) or None


def _first_paragraph(body: str) -> str:
    paragraphs = _PARAGRAPH_RE.findall(body)
    text = _TAG_RE.sub(" ", paragraphs[0]) if paragraphs else "invalid_request"
    return sanitize(text, max_len=200) or "invalid_request"


def script_urls(html: str, base: str = DOCS_URL) -> list[str]:
    """Absolute URLs of the page's ``<script src>`` JavaScript files, in page order."""
    urls: list[str] = []
    for src in _SCRIPT_SRC_RE.findall(html):
        url = urljoin(base, src.strip())
        parts = urlsplit(url)
        if parts.scheme in ("http", "https") and parts.path.endswith(".js") and url not in urls:
            urls.append(url)
    return urls


async def fetch_client_id(
    http: ProviderHttp,
    *,
    timeout_s: float = AUTH_HTTP_TIMEOUT_S,
    log: logging.Logger | None = None,
) -> str:
    """Scrape the public API client id that Beatport's docs page uses.

    Raises ``ProviderUnavailable`` when the page or its scripts cannot be read or no script
    holds the id, ``RateLimited`` when Beatport asks us to slow down.
    """
    log = log or logger
    try:
        page = await http.get(DOCS_URL, timeout=timeout_s)
    except ProviderUnavailable as exc:
        raise ProviderUnavailable(
            f"could not load the Beatport docs page: {_scrub(str(exc))}"
        ) from None
    if page.status_code != 200:
        raise ProviderUnavailable(f"the Beatport docs page answered HTTP {page.status_code}")
    last_error: str | None = None
    for url in script_urls(page.text)[:MAX_SCRIPTS]:
        try:
            script = await http.get(url, timeout=timeout_s)
        except ProviderUnavailable as exc:
            last_error = _scrub(str(exc))
            log.debug("could not fetch Beatport docs script %s: %s", url, last_error)
            continue
        if script.status_code != 200:
            last_error = f"HTTP {script.status_code}"
            continue
        match = _CLIENT_ID_RE.search(script.text)
        if match:
            return match.group(1)
    message = "could not find API_CLIENT_ID on the Beatport docs page"
    if last_error:
        message += f" (last error: {last_error})"
    raise ProviderUnavailable(message)


def _consume_result(task: asyncio.Task[Any]) -> None:
    # Failures are recorded by the task itself; this only stops asyncio from warning about
    # an exception nobody awaited (background refreshes).
    if not task.cancelled():
        task.exception()


# --------------------------------------------------------------------------------------
# BeatportAuth
# --------------------------------------------------------------------------------------


class BeatportAuth:
    """Owns the Beatport token: loads it from the secrets store, refreshes it, logs in again
    when the refresh token is dead, and stores every new token.

    Concurrent callers share one refresh or login task, which survives a caller being
    cancelled (an RPC deadline), so its result is never wasted.
    """

    def __init__(
        self,
        secrets: SecretsView,
        http: ProviderHttp,
        *,
        clock: Clock | None = None,
        log: logging.Logger | None = None,
        mode: AuthMode = "password",
        cache: NamespacedCache | None = None,
        client_id: str | None = None,
        timeout_s: float = AUTH_HTTP_TIMEOUT_S,
    ) -> None:
        self._secrets = secrets
        self._http = http
        self._clock: Clock = clock or SystemClock()
        self._log = log or logger
        self._mode: AuthMode = mode
        self._cache = cache
        self._configured_client_id = client_id.strip() if client_id and client_id.strip() else None
        self._client_id = self._configured_client_id
        self._client_id_from_cache = False
        self._timeout = timeout_s
        self._token: TokenInfo | None = None
        self._issued_at: float | None = None  # monotonic time this process obtained _token
        self._loaded_at: float | None = None  # monotonic time of the last secrets read
        self._load_lock = asyncio.Lock()
        self._task: asyncio.Task[TokenInfo] | None = None
        self._failure: tuple[type[ProviderError], str] | None = None
        self._backoff_until = 0.0  # monotonic
        # An access token Beatport answered 401 to: never handed out again, whatever its
        # expiry says (its refresh token may still work).
        self._rejected: str | None = None

    @property
    def mode(self) -> AuthMode:
        return self._mode

    def current_token(self) -> TokenInfo | None:
        """The token in memory (no I/O)."""
        return self._token

    # -- public API ----------------------------------------------------------------------

    async def access_token(
        self, *, force_refresh: bool = False, rejected: str | None = None
    ) -> str:
        """A usable access token.

        - More than ``REFRESH_MARGIN_S`` left: returned as is.
        - Inside the margin but still valid: returned at once while a refresh runs in the
          background, so a slow refresh never delays a request.
        - Expired or missing: waits for the shared refresh (or password login).
        - ``force_refresh`` (after a 401): renews unless another caller already replaced the
          ``rejected`` token. The refused token is never handed out again.

        Raises ``AuthExpired`` when there is no way to get a token (no credentials, refresh
        and login rejected), ``ProviderUnavailable``/``RateLimited`` when Beatport cannot be
        reached. After a failure, further attempts wait for a backoff.
        """
        token = await self._load()
        now = self._clock.time()
        if token is not None and not force_refresh and token.access_token != self._rejected:
            left = token.expires_at - now
            if left > REFRESH_MARGIN_S:
                return token.access_token
            if left > 0:
                if self._backoff_error() is None:
                    self._kick_renew()
                return token.access_token
        if force_refresh and token is not None:
            if (
                rejected is not None
                and token.access_token not in (rejected, self._rejected)
                and token.expires_at > now
            ):
                return token.access_token  # someone else already replaced the rejected token
            self._rejected = token.access_token
            if self._is_fresh() and not self._renewing():
                refused = AuthExpired("Beatport rejected a freshly issued access token")
                self._remember_failure(refused)
                raise refused
        if not self._renewing():
            backoff = self._backoff_error()
            if backoff is not None:
                raise backoff
        renewed = await asyncio.shield(self._kick_renew())
        return renewed.access_token

    async def login_with_password(
        self, username: str | None = None, password: str | None = None
    ) -> TokenInfo:
        """Run the full password flow now and store the token.

        Without arguments the stored ``username``/``password`` secrets are used.
        """
        if not (username and password):
            stored_username, stored_password = await self._credentials()
            username = username or stored_username
            password = password or stored_password
        if not (username and password):
            raise _NotLoggedIn(
                "no Beatport username/password: set BEATPORT_USERNAME and BEATPORT_PASSWORD"
            )
        try:
            token = await self._login(username, password)
        except ProviderError as exc:
            self._remember_failure(exc)
            raise
        self._clear_failure()
        return token

    async def store_pasted_token(self, raw_json: str) -> TokenInfo:
        """Validate and store the JSON the browser received from ``/v4/auth/o/token/``.

        Raises ``AuthExpired`` (never echoing the pasted text) when it is not usable.
        """
        try:
            data = json.loads(raw_json)
        except (TypeError, ValueError):
            raise AuthExpired(
                "the pasted Beatport token is not valid JSON: paste the whole response of "
                "https://api.beatport.com/v4/auth/o/token/"
            ) from None
        try:
            token = token_from_response(data, now=self._clock.time())
        except ValueError as exc:
            raise AuthExpired(f"the pasted Beatport token is not usable: {exc}") from None
        await self._save(token)
        self._issued_at = None  # not issued here, so a 401 may still try a refresh
        self._clear_failure()
        self._log.info(
            "stored a pasted Beatport token (expires in %d min)", self._minutes_left(token)
        )
        return token

    async def status(self) -> tuple[bool, str | None]:
        """``(logged_in, reason)`` for health checks. No network."""
        token = await self._load()
        if self._usable(token):
            return True, None
        if self._renewing():
            return False, "logging in"
        if self._failure is not None:
            return False, self._failure[1]
        if token is not None:
            return False, "token expired"
        if self._mode == "password" and all(await self._credentials()):
            return False, "not logged in yet (login pending)"
        return False, "not logged in"

    async def prepare(self) -> None:
        """Startup: load the stored token and, when it is missing or about to expire, log in
        or refresh now. Raises the usual typed errors; does nothing without credentials."""
        token = await self._load()
        if token is not None and token.expires_at - self._clock.time() > STARTUP_REFRESH_MARGIN_S:
            return
        if token is None or not token.refresh_token:
            if self._mode != "password":
                return
            username, password = await self._credentials()
            if not (username and password):
                return
        await asyncio.shield(self._kick_renew())

    async def wait_idle(self) -> None:
        """Wait for a running refresh or login to finish (its errors are recorded, not
        raised here)."""
        task = self._task
        if task is not None and not task.done():
            await asyncio.wait({task})

    async def close(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task})

    async def client_id(self) -> str:
        """The docs page's public client id: config, then cache, then a fresh scrape."""
        if self._client_id:
            return self._client_id
        if self._cache is not None:
            cached: Any = None
            with contextlib.suppress(Exception):
                cached = await self._cache.get(CLIENT_ID_CACHE_KEY)
            if isinstance(cached, str) and cached:
                self._client_id, self._client_id_from_cache = cached, True
                return cached
        client_id = await fetch_client_id(self._http, timeout_s=self._timeout, log=self._log)
        self._client_id, self._client_id_from_cache = client_id, False
        if self._cache is not None:
            with contextlib.suppress(Exception):
                await self._cache.set(CLIENT_ID_CACHE_KEY, client_id, ttl_s=CLIENT_ID_TTL_S)
        return client_id

    # -- state ---------------------------------------------------------------------------

    def _renewing(self) -> bool:
        return self._task is not None and not self._task.done()

    def _is_fresh(self) -> bool:
        return (
            self._issued_at is not None
            and self._clock.monotonic() - self._issued_at < FRESH_TOKEN_S
        )

    def _minutes_left(self, token: TokenInfo) -> int:
        return max(0, int((token.expires_at - self._clock.time()) // 60))

    def _remember_failure(self, exc: ProviderError) -> None:
        if isinstance(exc, _NotLoggedIn):
            kind: type[ProviderError] = AuthExpired
            delay = NOT_LOGGED_IN_BACKOFF_S
        elif isinstance(exc, AuthExpired):
            kind, delay = AuthExpired, AUTH_FAILURE_BACKOFF_S
        elif isinstance(exc, RateLimited):
            kind, delay = RateLimited, max(exc.retry_after or TRANSIENT_FAILURE_BACKOFF_S, 1.0)
        else:
            kind, delay = ProviderUnavailable, TRANSIENT_FAILURE_BACKOFF_S
        self._failure = (kind, str(exc) or kind.__name__)
        self._backoff_until = self._clock.monotonic() + delay

    def _clear_failure(self) -> None:
        self._failure = None
        self._backoff_until = 0.0

    def _backoff_error(self) -> ProviderError | None:
        remaining = self._backoff_until - self._clock.monotonic()
        if self._failure is None or remaining <= 0:
            return None
        kind, message = self._failure
        if kind is RateLimited:
            return RateLimited(remaining, message)
        return kind(message)

    async def _load(self) -> TokenInfo | None:
        """The current token, re-reading the secrets store (throttled) whenever there is no
        usable token in memory, so a token pasted through the CLI is picked up live."""
        token = self._token
        if self._usable(token):
            return token
        if (
            self._loaded_at is not None
            and self._clock.monotonic() - self._loaded_at < RELOAD_INTERVAL_S
        ):
            return token
        async with self._load_lock:
            if (
                self._loaded_at is not None
                and self._clock.monotonic() - self._loaded_at < RELOAD_INTERVAL_S
            ):
                return self._token
            self._loaded_at = self._clock.monotonic()
            stored = await self._read_stored_token()
            if (
                stored is not None
                and stored.access_token != self._rejected
                and (self._token is None or stored.expires_at > self._token.expires_at)
            ):
                if self._token is not None:
                    self._log.info("using a newer Beatport token from the secrets store")
                self._token, self._issued_at = stored, None
                self._clear_failure()
            return self._token

    async def _read_stored_token(self) -> TokenInfo | None:
        try:
            raw = await self._secrets.get(TOKEN_SECRET)
        except Exception as exc:  # a broken keyring must not break the provider
            self._log.warning("could not read the stored Beatport token (%s)", type(exc).__name__)
            return None
        if not raw:
            return None
        try:
            return token_from_response(json.loads(raw), now=self._clock.time())
        except (TypeError, ValueError):
            self._log.warning("the stored Beatport token is unreadable; ignoring it")
            return None

    def _usable(self, token: TokenInfo | None) -> bool:
        return (
            token is not None
            and token.access_token != self._rejected
            and token.expires_at > self._clock.time()
        )

    async def _save(self, token: TokenInfo) -> None:
        self._token = token
        self._rejected = None
        self._issued_at = self._clock.monotonic()
        try:
            await self._secrets.set(TOKEN_SECRET, token.to_secret())
        except Exception as exc:
            self._log.warning(
                "could not store the Beatport token (%s); keeping it in memory only",
                type(exc).__name__,
            )

    async def _credentials(self) -> tuple[str | None, str | None]:
        try:
            username = await self._secrets.get(USERNAME_SECRET)
            password = await self._secrets.get(PASSWORD_SECRET)
        except Exception as exc:
            self._log.warning("could not read the Beatport credentials (%s)", type(exc).__name__)
            return None, None
        return username or None, password or None

    # -- renewal -------------------------------------------------------------------------

    def _kick_renew(self) -> asyncio.Task[TokenInfo]:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._renew(), name="beatport-auth")
            self._task.add_done_callback(_consume_result)
        return self._task

    async def _renew(self) -> TokenInfo:
        try:
            token = await self._obtain()
        except ProviderError as exc:
            self._remember_failure(exc)
            raise
        except Exception as exc:
            self._log.warning("Beatport login failed unexpectedly (%s)", type(exc).__name__)
            error = ProviderUnavailable(f"Beatport login failed ({type(exc).__name__})")
            self._remember_failure(error)
            raise error from None
        self._clear_failure()
        return token

    async def _obtain(self) -> TokenInfo:
        """Refresh the current token, else log in with the password. Network errors during a
        refresh propagate: logging in would fail the same way."""
        current = self._token
        refresh_rejected = False
        if current is not None and current.refresh_token:
            try:
                return await self._refresh(current)
            except AuthExpired as exc:
                refresh_rejected = True
                self._log.info("Beatport token refresh was rejected (%s)", exc)
        suffix = " (the refresh token was rejected)" if refresh_rejected else ""
        if self._mode == "password":
            username, password = await self._credentials()
            if username and password:
                return await self._login(username, password)
            raise _NotLoggedIn(
                "not logged in to Beatport: set BEATPORT_USERNAME and BEATPORT_PASSWORD or "
                "run the Beatport login command" + suffix
            )
        raise _NotLoggedIn(
            "Beatport token missing or expired: paste a new one with the Beatport login "
            "command" + suffix
        )

    async def _send(self, what: str, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """One auth request, with the HTTP layer's typed errors re-raised under scrubbed
        messages (the URL of the code exchange carries the authorization code)."""
        try:
            return await self._http.request(method, url, timeout=self._timeout, **kwargs)
        except RateLimited as exc:
            raise RateLimited(exc.retry_after, f"Beatport rate-limited the {what}") from None
        except AuthExpired:
            raise AuthExpired(f"Beatport rejected the {what} (HTTP 401)") from None
        except ProviderUnavailable as exc:
            raise ProviderUnavailable(f"Beatport {what} failed: {_scrub(str(exc))}") from None

    def _parse_token_response(self, resp: httpx.Response, what: str) -> TokenInfo:
        status = resp.status_code
        if status in (400, 401, 403):
            raise AuthExpired(f"Beatport rejected the {what} ({_api_error(_json_or_none(resp))})")
        if status == 429:
            raise RateLimited(_retry_after(resp), f"Beatport rate-limited the {what}")
        if status != 200:
            raise ProviderUnavailable(f"Beatport {what} answered HTTP {status}")
        data = _json_or_none(resp)
        try:
            return token_from_response(data, now=self._clock.time())
        except ValueError as exc:
            raise ProviderUnavailable(f"unexpected answer to the Beatport {what}: {exc}") from None

    async def _refresh(self, current: TokenInfo) -> TokenInfo:
        client_id = await self.client_id()
        resp = await self._send(
            "token refresh",
            "POST",
            TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": current.refresh_token,
                "client_id": client_id,
            },
            headers={"Authorization": f"Bearer {current.access_token}"},
        )
        token = self._parse_token_response(resp, "token refresh")
        if token.refresh_token is None:  # not rotated: keep using the old one
            token = token.model_copy(update={"refresh_token": current.refresh_token})
        await self._save(token)
        self._log.info(
            "refreshed the Beatport access token (valid for %d min)", self._minutes_left(token)
        )
        return token

    async def _login(self, username: str, password: str) -> TokenInfo:
        client_id = await self.client_id()
        try:
            token = await self._authorization_code_flow(client_id, username, password)
        except _ClientRejected:
            if not self._client_id_from_cache:
                raise
            # The cached id may be stale: Beatport can rotate the docs page's client.
            self._log.info("Beatport rejected the cached client id; fetching it again")
            await self._forget_client_id()
            client_id = await self.client_id()
            token = await self._authorization_code_flow(client_id, username, password)
        await self._save(token)
        self._log.info("logged in to Beatport (token valid for %d min)", self._minutes_left(token))
        return token

    async def _forget_client_id(self) -> None:
        self._client_id = self._configured_client_id
        self._client_id_from_cache = False
        if self._cache is not None:
            with contextlib.suppress(Exception):
                await self._cache.delete(CLIENT_ID_CACHE_KEY)

    async def _authorization_code_flow(
        self, client_id: str, username: str, password: str
    ) -> TokenInfo:
        # 1. Log in. The answer echoes the account and sets the session cookie.
        resp = await self._send(
            "login", "POST", LOGIN_URL, json={"username": username, "password": password}
        )
        if resp.status_code in (400, 401):
            raise AuthExpired(
                f"Beatport rejected the username or password ({_api_error(_json_or_none(resp))})"
            )
        if resp.status_code == 403:
            raise AuthExpired(
                'Beatport refused the password login (HTTP 403); use auth = "pasted-token"'
            )
        if resp.status_code == 429:
            raise RateLimited(_retry_after(resp), "Beatport rate-limited the login")
        if resp.status_code != 200:
            raise ProviderUnavailable(f"Beatport login answered HTTP {resp.status_code}")
        account = _json_or_none(resp)
        if not isinstance(account, Mapping) or "username" not in account or "email" not in account:
            raise AuthExpired(f"Beatport login failed ({_api_error(account)})")
        cookies = _session_cookies(resp)

        # 2. Authorization code, from the redirect to redirect_uri.
        resp = await self._send(
            "authorization request",
            "GET",
            AUTHORIZE_URL,
            params={"response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT_URI},
            headers={"Cookie": cookies} if cookies else None,
            follow_redirects=False,
        )
        if "invalid_request" in resp.text:
            raise _ClientRejected(f"Beatport OAuth error: {_first_paragraph(resp.text)}")
        code = _authorization_code(resp)

        # 3. Exchange the code for tokens. Form-encoded, as Beatport's docs show it: in the
        # query string (beets-beatport4, the docs frontend) the single-use code would land in
        # request logs. If Beatport ever ignores the body, the query string is the fallback.
        form = {
            "code": code,
            "grant_type": "authorization_code",
            "redirect_uri": REDIRECT_URI,
            "client_id": client_id,
        }
        what = "authorization code exchange"
        resp = await self._send(
            what, "POST", TOKEN_URL, data=form, headers={"Cookie": cookies} if cookies else None
        )
        if resp.status_code == 400 and _oauth_error(resp) in _PARAMS_NOT_READ:
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
            if cookies:
                headers["Cookie"] = cookies
            resp = await self._send(what, "POST", TOKEN_URL, params=form, headers=headers)
        return self._parse_token_response(resp, what)


def _authorization_code(resp: httpx.Response) -> str:
    """The ``code`` from the authorize redirect. Also looks at the redirect history and the
    final URL, in case the HTTP layer followed the redirect anyway."""
    candidates: list[str] = []
    location = resp.headers.get("location")
    if location:
        candidates.append(urljoin(AUTHORIZE_URL, location))
    candidates.extend(
        urljoin(AUTHORIZE_URL, hop.headers["location"])
        for hop in resp.history
        if "location" in hop.headers
    )
    with contextlib.suppress(RuntimeError):
        candidates.append(str(resp.url))
    queries = [parse_qs(urlsplit(url).query) for url in candidates]
    for query in queries:
        if query.get("code"):
            return query["code"][0]
    for query in queries:
        if query.get("error"):
            raise AuthExpired(f"Beatport OAuth error: {sanitize(query['error'][0], max_len=80)}")
    if not location:
        raise AuthExpired(
            f"Beatport OAuth redirect missing Location header; status={resp.status_code}"
        )
    # Beatport sends us back to its login page when the session cookie was not accepted.
    raise AuthExpired("Beatport did not issue an authorization code (login session not accepted)")


# --------------------------------------------------------------------------------------
# CLI entry
# --------------------------------------------------------------------------------------


class _MemorySecrets:
    """A throwaway SecretsView: lets a pasted token be checked before it replaces the
    stored one."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    async def get(self, name: str) -> str | None:
        return self.values.get(name)

    async def set(self, name: str, value: str) -> None:
        self.values[name] = value

    async def delete(self, name: str) -> None:
        self.values.pop(name, None)


async def interactive_login(
    secrets: SecretsView,
    http: ProviderHttp,
    *,
    username: str | None = None,
    password: str | None = None,
    pasted_json: str | None = None,
) -> str:
    """Log in from the command line and store the token in ``secrets``.

    - ``pasted_json`` given: validate the token JSON the user copied from the docs page,
      check it against ``/v4/my/account/`` (refreshing it if Beatport rejects the access
      token), then store it. A token Beatport rejects is not stored.
    - otherwise: run the password flow with ``username``/``password``, or with the stored
      ``BEATPORT_USERNAME``/``BEATPORT_PASSWORD`` when omitted. Credentials passed in are
      saved to ``secrets`` after a successful login, so the hub can log in again by itself.

    Returns a status line for the user; it never contains secrets. Raises ``AuthExpired``
    (rejected credentials or token, unusable pasted JSON), ``ProviderUnavailable`` or
    ``RateLimited`` with messages that are safe to print.
    """
    clock = SystemClock()
    if pasted_json is not None and pasted_json.strip():
        from hub.providers.beatport.api import BeatportApi  # api imports this module

        staging = _MemorySecrets()
        staged = BeatportAuth(staging, http, clock=clock, log=logger, mode="pasted-token")
        await staged.store_pasted_token(pasted_json)
        try:
            await BeatportApi(http, staged).account()
            check = "verified"
        except AuthExpired:
            raise AuthExpired(
                "Beatport rejected the pasted token; log in on https://api.beatport.com/v4/docs/ "
                "again and paste a fresh /v4/auth/o/token/ response"
            ) from None
        except (ProviderUnavailable, RateLimited) as exc:
            check = f"not verified: {exc}"
        token = staged.current_token()
        if token is None:  # pragma: no cover - store_pasted_token always sets one
            raise AuthExpired("the pasted Beatport token could not be read")
        await secrets.set(TOKEN_SECRET, token.to_secret())
        minutes = max(0, int((token.expires_at - clock.time()) // 60))
        renew = "it refreshes automatically" if token.refresh_token else "paste a new one then"
        return f"Stored the pasted Beatport token ({check}); it expires in {minutes} min, {renew}."

    auth = BeatportAuth(secrets, http, clock=clock, log=logger, mode="password")
    token = await auth.login_with_password(username, password)
    saved: list[str] = []
    for name, value in ((USERNAME_SECRET, username), (PASSWORD_SECRET, password)):
        if value and await secrets.get(name) != value:
            await secrets.set(name, value)
            saved.append(name)
    minutes = max(0, int((token.expires_at - clock.time()) // 60))
    status = f"Logged in to Beatport; the access token is valid for {minutes} min"
    status += " and refreshes automatically." if token.refresh_token else "."
    if saved:
        status += f" Saved the {' and '.join(saved)} to the secrets store."
    return status
