"""The party's two HTTP servers (docs/party.md, "Security" and "HTTP API").

``GuestServer`` serves the guest page and ``/api/*`` on 127.0.0.1, the cloudflared
tunnel's origin (with ``[party] lan`` also on the LAN). It is on the internet while the
tunnel runs, so everything it receives is hostile:

- Client address: the TCP peer; when the peer is loopback (cloudflared on this computer)
  and ``Cf-Connecting-IP`` parses as an IP address, that address instead. A remote client
  cannot pose as someone else by sending the header itself. IPv6 clients count per /64,
  the block one phone or one home usually gets.
- Rate limits, in memory, bounded and pruned (token buckets). Behind the tunnel all the
  phones on one Wi-Fi share a public address, so the address gets only a flood ceiling
  (3000 calls per minute) and the everyday allowance is per guest: 240 ``/api`` calls a
  minute per guest cookie, 600 a minute per address for calls without one (the page
  before joining), ``POST /api/join`` 120 a minute per address. Past them: ``429
  rate_limited`` with ``Retry-After``.
- Writes (POST, DELETE) need ``X-Party: 1``, POSTs a JSON body (``Content-Type:
  application/json``), and an ``Origin``, when sent, naming the request's host and port
  (any scheme: behind the tunnel the page is https while this server sees http). A
  cross-site form can send neither the header nor that content type, so this is the CSRF
  defence. Else ``403 forbidden``.
- The guest's token travels in the ``party_guest`` cookie, set by ``POST /api/join``:
  HttpOnly, SameSite=Lax, Path=/, two days, Secure when the request was https
  (``X-Forwarded-Proto`` or ``Cf-Visitor``, believed from a loopback peer only). Every
  guest call hands the API the cookie's token, or None without one.
- Bodies are capped at 16 KiB and validated (``400 bad_request``); a ``PartyError``
  answers its code's status (``{"error", "code", "retry_after_s"}``, ``Retry-After`` when
  it has a wait); anything else ``500`` ``{"error": "Something went wrong", "code":
  "internal"}``, logged with its traceback, never with details in the answer.

``DjServer`` serves the DJ page, the poster and ``/dj/api/*`` on 127.0.0.1 only. It
refuses any client that is not loopback, any request that came through Cloudflare or
another proxy (``Cf-Connecting-IP``, ``Cf-Ray``, ``Cdn-Loop``, ``Cf-Visitor``,
``X-Forwarded-For``), and any ``Host`` that is not a loopback name, so a web page using
DNS rebinding cannot reach it either. ``/dj?t=<token>`` checks the DJ token, sets the
``party_dj`` cookie (HttpOnly, SameSite=Strict, Path=/dj) and redirects to ``/dj``, so
the token leaves the address bar. Everything but ``/`` and ``/dj`` needs that cookie or
``Authorization: Bearer <token>``: the poster answers the sign-in page without it,
the rest ``403 forbidden``. Writes follow the guest server's rules.

Both servers send a strict Content-Security-Policy (the pages' own scripts and styles
only, covers from https:), ``nosniff``, ``no-referrer``, no framing, ``no-store`` on the
APIs and the pages (assets are cached for a few minutes), and keep no access log: the
debug line per request names the path without its query, so a guest's search never
reaches the log and a DJ link's token never at all.

Static files come from ``static/guest`` and ``static/dj``. A file is served only when its
name (letters, digits, ``.``, ``_``, ``-``; a whitelisted extension) is exactly the name
of a regular file listed in that directory: no subdirectory, no symlink, no ``..``, no
Windows alias (8.3 names, device names, trailing dots, a different case) can match.
"""

from __future__ import annotations

import asyncio
import hmac
import ipaddress
import json
import logging
import math
import os
import re
import time
from collections import OrderedDict
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path
from typing import Any, ClassVar, TypeVar
from urllib.parse import urlsplit

from aiohttp import hdrs, web
from aiohttp.typedefs import Handler
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from hub.config import PartyConfig
from hub.party.models import (
    DJ_COOKIE,
    GUEST_COOKIE,
    DjGuestAction,
    DjRequestAction,
    DjSessionAction,
    PartyApi,
    PartyError,
)
from hub.party.qr import qr_svg

M = TypeVar("M", bound=BaseModel)

STATIC_DIR = Path(__file__).parent / "static"
MAX_BODY_BYTES = 16 * 1024
MAX_ASSET_BYTES = 4 * 1024 * 1024  # a page asset bigger than this is a mistake, not served
GUEST_COOKIE_MAX_AGE_S = 2 * 24 * 3600
# The DJ token survives restarts, so the DJ's browser may remember it for a month.
DJ_COOKIE_MAX_AGE_S = 30 * 24 * 3600

CSP = (
    "default-src 'self'; img-src 'self' https: data:; style-src 'self'; script-src 'self'; "
    "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; "
    "object-src 'none'"
)
SECURITY_HEADERS: dict[str, str] = {
    "Content-Security-Policy": CSP,
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
}
NO_STORE = "no-store"

ASSET_TYPES: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".svg": "image/svg+xml; charset=utf-8",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".webmanifest": "application/manifest+json; charset=utf-8",
    ".json": "application/json; charset=utf-8",
}
_ASSET_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", re.ASCII)
_ID_RE = re.compile(r"[1-9][0-9]{0,17}", re.ASCII)
_GUEST_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}", re.ASCII)
# What a token in a cookie may look like (base64 and URL-safe alphabets); anything else is
# treated as no cookie at all.
_TOKEN_RE = re.compile(r"[A-Za-z0-9._~+/=-]{8,256}", re.ASCII)

WRITE_METHODS = frozenset({hdrs.METH_POST, hdrs.METH_PUT, hdrs.METH_PATCH, hdrs.METH_DELETE})
CSRF_HEADER = "X-Party"
# Headers Cloudflare (or any reverse proxy) adds: the DJ server is never behind one.
PROXY_HEADERS = ("Cf-Connecting-IP", "Cf-Ray", "Cdn-Loop", "Cf-Visitor", "X-Forwarded-For")
LOOPBACK_NAMES = frozenset({"127.0.0.1", "localhost", "::1"})
_DEFAULT_PORTS = (80, 443)
_MIN_SEARCH_CHARS = 2
_MAX_SEARCH_CHARS = 80
_MAX_REF_CHARS = 300
_MAX_ERROR_CHARS = 300
_MAX_LOGGED_PATH = 200

# Shown by GET /dj (and /dj/poster) without a valid DJ cookie. No styles: the CSP allows
# none inline, and the DJ's stylesheet is behind the cookie.
SIGN_IN_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>DJ page</title>
</head>
<body>
<h1>Open the DJ link</h1>
<p>This page needs the DJ link that <code>hub run</code> printed when the party started
(it ends in <code>/dj?t=...</code>). Open that link once in this browser; it remembers
you afterwards.</p>
</body>
</html>
"""


# --------------------------------------------------------------------------------------
# Request bodies
# --------------------------------------------------------------------------------------


class _Body(BaseModel):
    # Strict: no "true" for true, no number for a string; an unknown field is a mistake.
    model_config = ConfigDict(extra="forbid", strict=True)


# Lengths here only bound what reaches the service; it applies the real rules (a name of 1
# to 24 characters, max_message_chars) with messages fit for the page.
class _JoinBody(_Body):
    name: str = Field(max_length=200)
    code: str | None = Field(default=None, max_length=128)


class _NameBody(_Body):
    name: str = Field(max_length=200)


class _RequestBody(_Body):
    ref: str = Field(min_length=1, max_length=_MAX_REF_CHARS)
    message: str | None = Field(default=None, max_length=2000)


class _VoteBody(_Body):
    on: bool


class _DjRequestBody(_Body):
    action: DjRequestAction
    note: str | None = Field(default=None, max_length=1000)


class _DjGuestBody(_Body):
    action: DjGuestAction


class _DjSessionBody(_Body):
    action: DjSessionAction
    text: str | None = Field(default=None, max_length=1000)


async def _body(request: web.Request, model: type[M]) -> M:
    raw = await request.read()  # 413 past client_max_size
    if not raw.strip():
        raise PartyError("bad_request", "A JSON body is required")
    try:
        return model.model_validate_json(raw)
    except ValidationError as exc:
        raise PartyError("bad_request", f"Malformed request: {_short(exc)}") from None


def _short(exc: ValidationError) -> str:
    # Field names and pydantic's message only: never the value the client sent.
    parts = [
        f"{'.'.join(str(p) for p in err.get('loc', ())) or 'body'}: {err.get('msg', 'invalid')}"
        for err in exc.errors(include_url=False, include_input=False, include_context=False)
    ]
    return "; ".join(parts[:5]) or "invalid body"


# --------------------------------------------------------------------------------------
# Answers
# --------------------------------------------------------------------------------------


def _dumps(data: Any) -> bytes:
    try:
        return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except UnicodeEncodeError:
        # A lone surrogate slipped through: ASCII escapes keep the JSON valid.
        return json.dumps(data, separators=(",", ":")).encode("ascii")


def _json(data: BaseModel | dict[str, Any], *, status: int = 200) -> web.Response:
    if isinstance(data, BaseModel):
        data = data.model_dump(mode="json")
    return web.Response(
        status=status, body=_dumps(data), content_type="application/json", charset="utf-8"
    )


def _error(status: int, code: str, message: str) -> web.Response:
    return _json({"error": message[:_MAX_ERROR_CHARS], "code": code}, status=status)


def _retry_seconds(value: float | None) -> int | None:
    if value is None:
        return None
    if not math.isfinite(value) or value <= 0:
        return 1
    return max(1, math.ceil(value))


def _party_error(err: PartyError) -> web.Response:
    retry = _retry_seconds(err.retry_after_s)
    body = {"error": err.message[:_MAX_ERROR_CHARS], "code": err.code, "retry_after_s": retry}
    resp = _json(body, status=err.status)
    if retry is not None:
        resp.headers[hdrs.RETRY_AFTER] = str(retry)
    return resp


_HTTP_MESSAGES = {
    404: "Not found",
    405: "Method not allowed",
    413: "The request is too large",
}


def _http_error(exc: web.HTTPException) -> web.Response:
    """The router's 404 and 405 and the body cap's 413, as the API's error JSON."""
    status = exc.status if exc.status >= 400 else 500
    code = "not_found" if status == 404 else "bad_request" if status < 500 else "internal"
    resp = _error(status, code, _HTTP_MESSAGES.get(status, "Bad request"))
    if hdrs.ALLOW in exc.headers:
        resp.headers[hdrs.ALLOW] = exc.headers[hdrs.ALLOW]
    return resp


def _html(text: str, *, status: int = 200) -> web.Response:
    return web.Response(
        status=status,
        body=text.encode("utf-8"),
        headers={hdrs.CONTENT_TYPE: ASSET_TYPES[".html"], hdrs.CACHE_CONTROL: NO_STORE},
    )


def _sign_in() -> web.Response:
    """401: the page saying to open the DJ link from hub run's output."""
    resp = _html(SIGN_IN_PAGE, status=401)
    resp.headers[hdrs.WWW_AUTHENTICATE] = "Bearer"
    return resp


async def _secure_headers(request: web.Request, response: web.StreamResponse) -> None:
    """``on_response_prepare``: every answer, errors and the router's own included."""
    for name, value in SECURITY_HEADERS.items():
        response.headers[name] = value
    # APIs and pages: never cached. Assets set their own short max-age.
    response.headers.setdefault(hdrs.CACHE_CONTROL, NO_STORE)
    response.headers[hdrs.SERVER] = "hub"  # not aiohttp's version string, for the internet


def _logged_path(request: web.Request) -> str:
    # Percent-encoded and without the query: no search text, no token, no control
    # characters in the log.
    return request.rel_url.raw_path[:_MAX_LOGGED_PATH]


# --------------------------------------------------------------------------------------
# Who is asking
# --------------------------------------------------------------------------------------


def _ip(value: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        ip = ipaddress.ip_address(value.strip())
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def is_loopback(address: str | None) -> bool:
    ip = _ip(address or "")
    return ip is not None and ip.is_loopback


def client_address(request: web.Request) -> str:
    """The guest's address: ``Cf-Connecting-IP`` when the peer is loopback (cloudflared)
    and the header is an IP address, else the TCP peer."""
    peer = request.remote or ""
    if is_loopback(peer):
        forwarded = request.headers.get("Cf-Connecting-IP", "")
        ip = _ip(forwarded) if 0 < len(forwarded) <= 64 else None
        if ip is not None:
            return str(ip)
    ip = _ip(peer)
    return str(ip) if ip is not None else peer or "unknown"


def rate_key(address: str) -> str:
    """The rate limits' key for an address: IPv6 per /64 (one subscriber's block, which
    privacy addressing rotates within), IPv4 as is."""
    ip = _ip(address)
    if isinstance(ip, ipaddress.IPv6Address):
        return str(ipaddress.IPv6Network((int(ip) >> 64 << 64, 64)))
    return str(ip) if ip is not None else address


def _is_https(request: web.Request) -> bool:
    """Whether the guest's browser used https. The forwarding headers count only from a
    loopback peer (cloudflared); a remote client could send them itself."""
    if request.secure:
        return True
    if not is_loopback(request.remote):
        return False
    proto = request.headers.get("X-Forwarded-Proto", "").split(",", 1)[0].strip().lower()
    if proto == "https":
        return True
    visitor = request.headers.get("Cf-Visitor", "")
    if not visitor or len(visitor) > 200:
        return False
    try:
        data = json.loads(visitor)
    except ValueError:
        return False
    return isinstance(data, dict) and data.get("scheme") == "https"


def _hostname(host: str) -> str | None:
    """The name in a ``Host`` header, lowercased, without brackets or port."""
    try:
        return urlsplit(f"//{host.strip()}").hostname
    except ValueError:  # "[::1" and the like
        return None


def _host_port(hostname: str | None, port: int | None) -> tuple[str, int | None]:
    # The default ports are one: an Origin says https://x (443) where the Host says x.
    return (hostname or "").lower().rstrip("."), None if port in _DEFAULT_PORTS else port


def _origin_matches(request: web.Request) -> bool:
    """No ``Origin``, or one naming the request's ``Host`` (scheme ignored)."""
    origin = request.headers.get(hdrs.ORIGIN)
    if origin is None:
        return True
    host = request.headers.get(hdrs.HOST, "")
    try:
        got = urlsplit(origin.strip())
        want = urlsplit(f"//{host.strip()}")
        if not got.scheme or not got.hostname or not want.hostname:
            return False  # "null", or no Host to compare with
        return _host_port(got.hostname, got.port) == _host_port(want.hostname, want.port)
    except ValueError:  # a port that is not a number
        return False


def _write_refusal(request: web.Request) -> str | None:
    """Why a write is refused (CSRF rules), or None."""
    if request.method not in WRITE_METHODS:
        return None
    if request.headers.get(CSRF_HEADER, "").strip() != "1":
        return "This request was refused (X-Party header missing)"
    if request.method != hdrs.METH_DELETE and request.content_type.lower() != "application/json":
        return "This request was refused (a JSON body is required)"
    if not _origin_matches(request):
        return "This request was refused (cross-site)"
    return None


def _cookie_token(request: web.Request, name: str) -> str | None:
    value = request.cookies.get(name)
    return value if value is not None and _TOKEN_RE.fullmatch(value) else None


def _same_secret(given: str, expected: str) -> bool:
    if not expected:  # a missing token must never match a missing one
        return False
    return hmac.compare_digest(given.encode("utf-8", "replace"), expected.encode("utf-8"))


def _positive_id(request: web.Request) -> int:
    raw = request.match_info.get("id", "")
    if _ID_RE.fullmatch(raw) is None:
        raise PartyError("bad_request", "The id must be a positive number")
    return int(raw)


# --------------------------------------------------------------------------------------
# Rate limits
# --------------------------------------------------------------------------------------


class RateLimiter:
    """``limit`` calls per ``per_s`` seconds per key, as token buckets: a key may spend up
    to ``limit`` at once, then one more each ``per_s / limit`` seconds.

    Bounded: at most ``max_keys`` buckets. The least recently used ones come first; those
    idle long enough to be full again are dropped (nothing is lost: a new bucket is
    full), and past ``max_keys`` the least recently used goes regardless."""

    def __init__(
        self,
        limit: int,
        per_s: float = 60.0,
        *,
        max_keys: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._limit = float(max(1, limit))
        self._per_s = per_s
        self._rate = self._limit / per_s  # tokens per second
        self._max_keys = max(1, max_keys)
        self._clock = clock
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()  # tokens, at

    def __len__(self) -> int:
        return len(self._buckets)

    def take(self, key: str) -> float:
        """0.0 when the call may go ahead (and is counted), else the seconds until one
        may. Refused calls cost nothing, so a client hammering away does not dig a hole."""
        now = self._clock()
        self._prune(now)
        tokens, at = self._buckets.pop(key, (self._limit, now))
        tokens = min(self._limit, tokens + max(0.0, now - at) * self._rate)
        if tokens >= 1.0:
            self._buckets[key] = (tokens - 1.0, now)
            return 0.0
        self._buckets[key] = (tokens, now)
        return (1.0 - tokens) / self._rate

    def _prune(self, now: float) -> None:
        while self._buckets:
            key, (_tokens, at) = next(iter(self._buckets.items()))
            if now - at < self._per_s and len(self._buckets) < self._max_keys:
                break
            del self._buckets[key]


# --------------------------------------------------------------------------------------
# Static files
# --------------------------------------------------------------------------------------


def _read_asset(folder: Path, name: str) -> bytes | None:
    """The bytes of the regular file ``folder/name``, or None. ``name`` must be exactly an
    entry of the folder's listing, which rules out every alias a path could take."""
    try:
        with os.scandir(folder) as entries:
            entry = next((e for e in entries if e.name == name), None)
        if entry is None or entry.is_symlink() or not entry.is_file(follow_symlinks=False):
            return None
        with open(entry.path, "rb") as fh:
            data = fh.read(MAX_ASSET_BYTES + 1)
    except OSError:
        return None
    return data if len(data) <= MAX_ASSET_BYTES else None


def _asset_type(name: str) -> str | None:
    if _ASSET_NAME_RE.fullmatch(name) is None or ".." in name:
        return None
    return ASSET_TYPES.get(os.path.splitext(name)[1].lower())


# --------------------------------------------------------------------------------------
# The servers
# --------------------------------------------------------------------------------------


class _PartyServer:
    """What both servers share: the app, binding, error answers, headers, files."""

    shutdown_timeout_s: ClassVar[float] = 2.0
    asset_max_age_s: ClassVar[int] = 300
    _what: ClassVar[str] = "party"
    _folder: ClassVar[str] = ""

    def __init__(
        self,
        api: PartyApi,
        *,
        config: PartyConfig,
        log: logging.Logger,
        static_dir: Path | None = None,
    ) -> None:
        self._api = api
        self._config = config
        self._log = log
        self._static = (static_dir or STATIC_DIR) / self._folder
        self._runner: web.AppRunner | None = None
        self._port = 0

    @property
    def port(self) -> int:
        """The bound port; 0 before ``start``."""
        return self._port

    # -- lifecycle -----------------------------------------------------------------------

    def create_app(self) -> web.Application:
        app = web.Application(client_max_size=MAX_BODY_BYTES, middlewares=[self._middleware])
        app.on_response_prepare.append(_secure_headers)
        self._routes(app.router)
        return app

    def _routes(self, router: web.UrlDispatcher) -> None:
        raise NotImplementedError

    async def _listen(self, hosts: Sequence[str], port: int) -> int:
        """Bind every host on one port (``port`` 0: the first host picks a free one)."""
        if self._runner is not None:
            raise RuntimeError(f"the {self._what} server is already started")
        targets = _bind_hosts(hosts)
        if not targets:
            raise ValueError(f"the {self._what} server has no address to listen on")
        # access_log=None: guests' searches and the DJ link's token stay out of the log.
        runner = web.AppRunner(
            self.create_app(), access_log=None, shutdown_timeout=self.shutdown_timeout_s
        )
        await runner.setup()
        bound = port
        try:
            for host in targets:
                site = web.TCPSite(runner, host, bound)
                await site.start()
                if not bound:
                    bound = int(runner.addresses[0][1])
        except BaseException:
            await runner.cleanup()
            raise
        self._runner = runner
        self._port = bound
        return bound

    async def stop(self) -> None:
        runner, self._runner = self._runner, None
        if runner is not None:
            await runner.cleanup()

    # -- plumbing ------------------------------------------------------------------------

    @web.middleware
    async def _middleware(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        started = time.perf_counter()
        try:
            resp = await self._dispatch(request, handler)
        except PartyError as err:
            resp = _party_error(err)
        except web.HTTPException as exc:
            resp = _http_error(exc)
        except ConnectionError:
            # The client left mid-answer; this placeholder goes nowhere.
            resp = web.Response(status=500)
        except Exception:
            self._log.exception(
                "%s server: %s %s failed", self._what, request.method, _logged_path(request)
            )
            resp = _error(500, "internal", "Something went wrong")
        self._log.debug(
            "%s %s %s -> %d in %.1f ms",
            self._what,
            request.method,
            _logged_path(request),
            resp.status,
            (time.perf_counter() - started) * 1000,
        )
        return resp

    async def _dispatch(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        raise NotImplementedError

    async def _file(self, name: str, *, cache: str) -> web.Response:
        ctype = _asset_type(name)
        data = None if ctype is None else await asyncio.to_thread(_read_asset, self._static, name)
        if ctype is None or data is None:
            raise PartyError("not_found", "Not found")
        return web.Response(
            body=data, headers={hdrs.CONTENT_TYPE: ctype, hdrs.CACHE_CONTROL: cache}
        )

    async def _page(self, name: str) -> web.Response:
        return await self._file(name, cache=NO_STORE)


def _bind_hosts(hosts: Sequence[str]) -> list[str]:
    """Distinct hosts; a wildcard address covers the specific ones (binding both on one
    port fails on most systems)."""
    unique = list(dict.fromkeys(h.strip() for h in hosts if h and h.strip()))
    wildcards = [h for h in unique if h in ("0.0.0.0", "::")]
    return wildcards or unique


def _url(host: str, port: int) -> str:
    return f"http://[{host}]:{port}" if ":" in host else f"http://{host}:{port}"


class GuestServer(_PartyServer):
    """The guest page and ``/api/*`` (module docstring). ``start(hosts, port)`` binds
    every host on one port and returns it."""

    # Behind the tunnel, every phone on the venue's Wi-Fi shares one public address, so
    # the address only gets a ceiling against floods; the everyday allowance is per guest.
    calls_per_minute: ClassVar[int] = 240  # per guest (their cookie), /api calls
    address_calls_per_minute: ClassVar[int] = 3000  # per client address, every call
    anonymous_calls_per_minute: ClassVar[int] = 600  # per address, /api calls without a cookie
    joins_per_minute: ClassVar[int] = 120  # per client address, POST /api/join (a crowd)
    rate_limit_keys: ClassVar[int] = 10_000  # addresses (and guests) remembered, at most
    _what: ClassVar[str] = "party guest"
    _folder: ClassVar[str] = "guest"

    def __init__(
        self,
        api: PartyApi,
        *,
        config: PartyConfig,
        log: logging.Logger,
        static_dir: Path | None = None,
    ) -> None:
        super().__init__(api, config=config, log=log, static_dir=static_dir)
        keys = self.rate_limit_keys
        self._addresses = RateLimiter(self.address_calls_per_minute, max_keys=keys)
        self._guests = RateLimiter(self.calls_per_minute, max_keys=keys)
        self._anonymous = RateLimiter(self.anonymous_calls_per_minute, max_keys=keys)
        self._joins = RateLimiter(self.joins_per_minute, max_keys=keys)

    async def start(self, hosts: Sequence[str], port: int) -> int:
        bound = await self._listen(hosts, port)
        urls = ", ".join(_url(host, bound) for host in _bind_hosts(hosts))
        self._log.info("party guest page listening on %s", urls)
        return bound

    def _routes(self, router: web.UrlDispatcher) -> None:
        router.add_get("/", self._index)
        router.add_get("/assets/{name}", self._asset)
        # No HEAD on the API: a HEAD /api/search would run a search for nothing.
        router.add_get("/api/state", self._state, allow_head=False)
        router.add_post("/api/join", self._join, name="join")
        router.add_post("/api/name", self._rename)
        router.add_get("/api/search", self._search, allow_head=False)
        router.add_post("/api/requests", self._request)
        router.add_post("/api/requests/{id}/vote", self._vote)
        router.add_delete("/api/requests/{id}", self._withdraw)
        router.add_get("/api/queue", self._queue, allow_head=False)

    async def _dispatch(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        key = rate_key(client_address(request))
        wait = self._addresses.take(key)
        if not wait and request.path.startswith("/api/"):
            token = _cookie_token(request, GUEST_COOKIE)
            if token is not None:
                # A made-up cookie only buys its own bucket under the address's ceiling.
                wait = self._guests.take("guest:" + token)
            else:
                wait = self._anonymous.take(key)
        if not wait and request.match_info.route.name == "join":
            wait = self._joins.take(key)
        if wait:
            raise PartyError(
                "rate_limited", "Too many requests: try again in a moment", retry_after_s=wait
            )
        refusal = _write_refusal(request)
        if refusal is not None:
            raise PartyError("forbidden", refusal)
        return await handler(request)

    # -- pages ---------------------------------------------------------------------------

    async def _index(self, request: web.Request) -> web.Response:
        return await self._page("index.html")

    async def _asset(self, request: web.Request) -> web.Response:
        return await self._file(request.match_info["name"], cache=f"max-age={self.asset_max_age_s}")

    # -- API -----------------------------------------------------------------------------

    async def _state(self, request: web.Request) -> web.Response:
        return _json(await self._api.state(_cookie_token(request, GUEST_COOKIE)))

    async def _join(self, request: web.Request) -> web.Response:
        body = await _body(request, _JoinBody)
        token, state = await self._api.join(body.name, body.code)
        if _TOKEN_RE.fullmatch(token) is None:
            # It would not come back from the browser as it went out.
            raise RuntimeError("the party service made a guest token unfit for a cookie")
        resp = _json(state)
        resp.set_cookie(
            GUEST_COOKIE,
            token,
            max_age=GUEST_COOKIE_MAX_AGE_S,
            path="/",
            httponly=True,
            samesite="Lax",
            secure=_is_https(request) or None,
        )
        return resp

    async def _rename(self, request: web.Request) -> web.Response:
        body = await _body(request, _NameBody)
        return _json(await self._api.rename(_cookie_token(request, GUEST_COOKIE), body.name))

    async def _search(self, request: web.Request) -> web.Response:
        text = request.query.get("q", "").strip()
        if not _MIN_SEARCH_CHARS <= len(text) <= _MAX_SEARCH_CHARS:
            raise PartyError(
                "bad_request",
                f"Search for {_MIN_SEARCH_CHARS} to {_MAX_SEARCH_CHARS} characters",
            )
        return _json(await self._api.search(_cookie_token(request, GUEST_COOKIE), text))

    async def _request(self, request: web.Request) -> web.Response:
        body = await _body(request, _RequestBody)
        answer = await self._api.request(
            _cookie_token(request, GUEST_COOKIE), body.ref, body.message
        )
        return _json(answer)

    async def _vote(self, request: web.Request) -> web.Response:
        request_id = _positive_id(request)
        body = await _body(request, _VoteBody)
        token = _cookie_token(request, GUEST_COOKIE)
        return _json(await self._api.vote(token, request_id, body.on))

    async def _withdraw(self, request: web.Request) -> web.Response:
        request_id = _positive_id(request)
        await self._api.withdraw(_cookie_token(request, GUEST_COOKIE), request_id)
        return web.Response(status=204)

    async def _queue(self, request: web.Request) -> web.Response:
        return _json(await self._api.queue(_cookie_token(request, GUEST_COOKIE)))


class DjServer(_PartyServer):
    """The DJ page, the poster and ``/dj/api/*`` on 127.0.0.1 (module docstring).
    ``start(port)`` returns the bound port."""

    _what: ClassVar[str] = "party DJ"
    _folder: ClassVar[str] = "dj"
    # Routes reachable without the DJ token: they sign in or say how to.
    _PUBLIC_ROUTES: ClassVar[frozenset[str]] = frozenset({"root", "dj"})

    def __init__(
        self,
        api: PartyApi,
        *,
        config: PartyConfig,
        log: logging.Logger,
        static_dir: Path | None = None,
    ) -> None:
        super().__init__(api, config=config, log=log, static_dir=static_dir)
        self._qr: tuple[str, str] | None = None  # (link, svg): the link rarely changes

    async def start(self, port: int) -> int:
        bound = await self._listen(["127.0.0.1"], port)
        self._log.info(
            "party DJ page listening on %s/dj (sign in with the DJ link)",
            _url("127.0.0.1", bound),
        )
        return bound

    def _routes(self, router: web.UrlDispatcher) -> None:
        router.add_get("/", self._root, name="root")
        router.add_get("/dj", self._dj, name="dj")
        router.add_get("/dj/poster", self._poster, name="poster")
        router.add_get("/dj/assets/{name}", self._asset)
        router.add_get("/dj/api/state", self._state, allow_head=False)
        router.add_post("/dj/api/requests/{id}", self._request_action)
        router.add_post("/dj/api/guests/{id}", self._guest_action)
        router.add_post("/dj/api/session", self._session)
        router.add_get("/dj/api/qr.svg", self._qr_svg, allow_head=False)
        router.add_get("/dj/api/export.csv", self._export, allow_head=False)

    async def _dispatch(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        if not is_loopback(request.remote):
            raise PartyError("forbidden", "The DJ page answers on this computer only")
        if any(name in request.headers for name in PROXY_HEADERS):
            raise PartyError("forbidden", "The DJ page is never served through a tunnel")
        if _hostname(request.headers.get(hdrs.HOST, "")) not in LOOPBACK_NAMES:
            raise PartyError("forbidden", "Open the DJ page at 127.0.0.1")
        refusal = _write_refusal(request)
        if refusal is not None:
            raise PartyError("forbidden", refusal)
        # Decided by the route matched, not the path's spelling: an unknown path needs the
        # token too, so it reveals nothing.
        if request.match_info.route.name not in self._PUBLIC_ROUTES:
            if not await self._authorized(request):
                if request.match_info.route.name == "poster":
                    return _sign_in()
                raise PartyError("forbidden", "Open the DJ link printed by hub run")
        return await handler(request)

    async def _authorized(self, request: web.Request) -> bool:
        """The DJ cookie or ``Authorization: Bearer <token>`` carries the DJ token."""
        expected = await self._api.dj_token()
        cookie = request.cookies.get(DJ_COOKIE)
        if cookie and _same_secret(cookie, expected):
            return True
        scheme, _, value = request.headers.get(hdrs.AUTHORIZATION, "").partition(" ")
        return scheme.lower() == "bearer" and _same_secret(value.strip(), expected)

    # -- pages ---------------------------------------------------------------------------

    async def _root(self, request: web.Request) -> web.Response:
        return web.Response(status=303, headers={hdrs.LOCATION: "/dj"})

    async def _dj(self, request: web.Request) -> web.Response:
        given = request.query.get("t")
        if given is not None:
            expected = await self._api.dj_token()
            if not _same_secret(given.strip(), expected):
                self._log.warning("party: a DJ link with a wrong token was opened")
                return _sign_in()
            # Into the cookie, and out of the address bar (and the browser's history).
            resp = web.Response(status=303, headers={hdrs.LOCATION: "/dj"})
            resp.set_cookie(
                DJ_COOKIE,
                expected,
                max_age=DJ_COOKIE_MAX_AGE_S,
                path="/dj",
                httponly=True,
                samesite="Strict",
            )
            return resp
        if not await self._authorized(request):
            return _sign_in()
        return await self._page("index.html")

    async def _poster(self, request: web.Request) -> web.Response:
        return await self._page("poster.html")

    async def _asset(self, request: web.Request) -> web.Response:
        # private: behind the DJ token, so no shared cache may keep it.
        return await self._file(
            request.match_info["name"], cache=f"private, max-age={self.asset_max_age_s}"
        )

    # -- API -----------------------------------------------------------------------------

    async def _state(self, request: web.Request) -> web.Response:
        reference = request.query.get("reference", "").strip() or None
        if reference is not None and len(reference) > _MAX_REF_CHARS:
            raise PartyError("bad_request", "The reference is too long")
        return _json(await self._api.dj_state(reference))

    async def _request_action(self, request: web.Request) -> web.Response:
        request_id = _positive_id(request)
        body = await _body(request, _DjRequestBody)
        return _json(await self._api.dj_request(request_id, body.action, body.note))

    async def _guest_action(self, request: web.Request) -> web.Response:
        guest_id = request.match_info["id"]
        if _GUEST_ID_RE.fullmatch(guest_id) is None:
            raise PartyError("bad_request", "Malformed guest id")
        body = await _body(request, _DjGuestBody)
        return _json(await self._api.dj_guest(guest_id, body.action))

    async def _session(self, request: web.Request) -> web.Response:
        body = await _body(request, _DjSessionBody)
        return _json(await self._api.dj_session(body.action, body.text))

    async def _qr_svg(self, request: web.Request) -> web.Response:
        link = await self._api.guest_link()
        if not link:
            raise PartyError("not_found", "There is no guest link yet")
        if self._qr is None or self._qr[0] != link:
            self._qr = (link, qr_svg(link))
        return web.Response(
            body=self._qr[1].encode("utf-8"),
            headers={hdrs.CONTENT_TYPE: ASSET_TYPES[".svg"], hdrs.CACHE_CONTROL: NO_STORE},
        )

    async def _export(self, request: web.Request) -> web.Response:
        text = await self._api.dj_export_csv()
        # A byte order mark, so Excel reads the guests' names as UTF-8 (not cp1252).
        if not text.startswith("﻿"):
            text = "﻿" + text
        filename = f"requests-{date.today().isoformat()}.csv"
        return web.Response(
            body=text.encode("utf-8", "replace"),
            headers={
                hdrs.CONTENT_TYPE: "text/csv; charset=utf-8",
                hdrs.CONTENT_DISPOSITION: f'attachment; filename="{filename}"',
                hdrs.CACHE_CONTROL: NO_STORE,
            },
        )
