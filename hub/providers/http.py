"""Provider HTTP: one ``httpx.AsyncClient`` per provider with rate limiting, retries and typed
errors in front. ``ProviderHttpClient`` implements ``ProviderHttp`` (``providers/base.py``).

Etiquette from the brief: per-provider rate limits, exponential backoff, ``Retry-After``
honoured. Rate limits are token buckets *per host*: every host a provider talks to gets its
own bucket at the provider's rate, and ``host_rate_limits`` overrides the rate for single
hosts or ``*.example.com`` patterns, so an image CDN never eats the API's budget. Engine
never waits, so a wait the server asks for that is longer than ``max_retry_wait_s`` is not
slept: ``RateLimited(retry_after)`` is raised at once and the host stays in cooldown, so
concurrent and later calls fail fast instead of hammering it.

Logs carry the method, scheme, host and path only. Headers (Authorization, cookies), query
strings, bodies and exception texts can all hold credentials, so they are never logged.
"""

from __future__ import annotations

import asyncio
import email.utils
import ipaddress
import logging
import math
import random
import re
import time
from collections import OrderedDict
from collections.abc import Mapping
from datetime import UTC
from typing import Any

import httpx

from hub import __version__
from hub.core.clock import Clock, SystemClock
from hub.providers.base import AuthExpired, ProviderUnavailable, RateLimited

# Statuses that mean "try again shortly". Other 5xx are answered at once: retrying a
# server bug only makes Engine wait longer for the same error.
RETRY_STATUSES = frozenset({429, 502, 503, 504})
# A Retry-After beyond this is a server bug; do not lock a provider out for days.
MAX_RETRY_AFTER_S = 24 * 3600.0
# Per-host buckets kept per client. The least recently used one is dropped beyond this; a
# bucket idle for one interval is full again, so dropping an idle one loses nothing.
MAX_HOST_BUCKETS = 256

_DELAY_SECONDS_RE = re.compile(r"\d+(?:\.\d+)?")
_BAD_HOST_CHARS = frozenset("/\\?#@*[] \t\r\n")


def default_user_agent() -> str:
    return f"engine-link-hub/{__version__}"


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Seconds to wait from a ``Retry-After`` header (delay-seconds or an HTTP-date), or
    None when it is absent or unparsable. ``now`` is epoch seconds (default: the wall clock).

    Dates in the past mean 0; values are capped at ``MAX_RETRY_AFTER_S``.
    """
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None
    if _DELAY_SECONDS_RE.fullmatch(text):
        seconds = float(text)
    else:
        try:
            when = email.utils.parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
        if when.tzinfo is None:  # "-0000": HTTP dates are always GMT
            when = when.replace(tzinfo=UTC)
        seconds = when.timestamp() - (time.time() if now is None else now)
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_S)


def redact_url(url: httpx.URL | str) -> str:
    """``scheme://host[:port]/path`` for logs: userinfo, query and fragment can hold secrets."""
    try:
        u = url if isinstance(url, httpx.URL) else httpx.URL(url)
    except (httpx.InvalidURL, TypeError, ValueError):
        return "<invalid url>"
    if not u.host:
        return u.path
    port = f":{u.port}" if u.port is not None else ""
    return f"{u.scheme}://{u.host}{port}{u.path}"


def _host_key(url: str) -> str:
    try:
        u = httpx.URL(url)
    except (httpx.InvalidURL, TypeError, ValueError):
        return ""
    return u.host if u.port is None else f"{u.host}:{u.port}"


def _host_name(url: str) -> str:
    """The lower-case ASCII (punycode) host name of ``url`` without the port, or ""."""
    try:
        raw = httpx.URL(url).raw_host
    except (httpx.InvalidURL, TypeError, ValueError):
        return ""
    return raw.decode("ascii", "replace").lower().rstrip(".")


def normalize_host_rate_limits(limits: Mapping[str, float] | None) -> dict[str, float]:
    """A validated copy of per-host rate limits (requests per second).

    Keys are host names (``"img.example.com"``, ``"127.0.0.1"``, ``"::1"``; international
    names in Unicode or punycode) or ``"*.example.com"``, which matches every subdomain of
    ``example.com`` but not ``example.com`` itself. Matching ignores case and ports. Rates
    must be positive; ``math.inf`` means unlimited. Raises ``ValueError``.
    """
    out: dict[str, float] = {}
    for raw, rate in (limits or {}).items():
        if not isinstance(raw, str):
            raise ValueError(f"host_rate_limits keys must be strings, not {raw!r}")
        text = raw.strip().lower().rstrip(".")
        wildcard = text.startswith("*.")
        name = text[2:] if wildcard else text
        if not wildcard and name.startswith("[") and name.endswith("]"):
            name = name[1:-1]  # "[::1]", as an IPv6 address is written in a URL
        if not name or any(c in _BAD_HOST_CHARS for c in name):
            raise ValueError(f"host_rate_limits: {raw!r} is not a host name or *.domain pattern")
        if ":" in name:
            try:
                if wildcard:
                    raise ValueError
                ipaddress.IPv6Address(name)
            except ValueError:
                raise ValueError(
                    f"host_rate_limits: {raw!r} has a port; limits apply to the whole host"
                ) from None
        else:
            name = _canonical_host(name, raw)
        if isinstance(rate, bool) or not isinstance(rate, int | float) or not rate > 0:
            raise ValueError(f"host_rate_limits[{raw!r}] must be a positive rate, not {rate!r}")
        out["*." + name if wildcard else name] = float(rate)
    return out


def _canonical_host(name: str, raw: str) -> str:
    # The ASCII form _host_name() compares, so Unicode and punycode spellings both match.
    host = _host_name(f"http://{name}/")
    if not host or "�" in host:
        raise ValueError(f"host_rate_limits: {raw!r} is not a valid host name")
    return host


def host_rate_for(host: str, limits: Mapping[str, float]) -> float | None:
    """The rate ``limits`` (normalized) set for ``host`` (an ASCII host name, punycode for
    international ones): an exact entry wins, then the longest matching ``*.domain``
    pattern; None when no entry matches."""
    host = host.lower().rstrip(".")
    exact = limits.get(host)
    if exact is not None:
        return exact
    best: float | None = None
    best_len = -1
    for pattern, rate in limits.items():
        if pattern.startswith("*.") and host.endswith(pattern[1:]) and len(pattern) > best_len:
            best, best_len = rate, len(pattern)
    return best


class RateLimiter:
    """Async token bucket: up to ``burst`` calls at once, refilled at ``rate_per_s``.

    ``rate_per_s=None`` means unlimited. Waiters are served in arrival order (they queue on
    an ``asyncio.Lock``, which is FIFO); a waiter cancelled while queued or sleeping gives
    its turn up without spending a token.

    Implemented as GCRA (the "virtual scheduling" form of a token bucket): after its one
    sleep a waiter takes its slot without re-reading the clock. That keeps the average rate
    exact and avoids a busy loop where ``time.monotonic()`` is coarse (15.6 ms on Windows
    before Python 3.13), which would make a re-check wake up a little early over and over.
    Waiting goes through ``clock.sleep`` so an injected test clock stays consistent with
    the ``clock.monotonic()`` readings; ``SystemClock.sleep`` is ``asyncio.sleep``.
    """

    def __init__(
        self, rate_per_s: float | None, *, burst: int = 1, clock: Clock | None = None
    ) -> None:
        if rate_per_s is not None and not rate_per_s > 0:  # also rejects NaN
            raise ValueError(f"rate_per_s must be positive or None, not {rate_per_s!r}")
        if burst < 1:
            raise ValueError(f"burst must be at least 1, not {burst!r}")
        self.rate_per_s = rate_per_s
        self.burst = burst
        self._clock: Clock = clock or SystemClock()
        if rate_per_s is None or math.isinf(rate_per_s):
            self._interval = 0.0
        else:
            self._interval = 1.0 / rate_per_s
        self._tolerance = (burst - 1) * self._interval
        self._tat: float | None = None  # theoretical arrival time of the next call
        self._lock = asyncio.Lock()

    @property
    def unlimited(self) -> bool:
        return self._interval == 0.0

    async def acquire(self) -> None:
        """Wait for a token."""
        if self._interval == 0.0:
            return
        async with self._lock:
            now = self._clock.monotonic()
            tat = now if self._tat is None else max(self._tat, now)
            wait = tat - self._tolerance - now
            if wait > 0:
                await self._clock.sleep(wait)
            self._tat = tat + self._interval


class ProviderHttpClient:
    """``ProviderHttp`` for one provider over its own ``httpx.AsyncClient``.

    Per attempt: wait out the host's cooldown (if any), take a token from the host's rate
    limit bucket, send. 429/502/503/504 and transport errors are retried up to
    ``max_retries`` times with exponential backoff plus jitter, or after the server's
    ``Retry-After``. Mapping: 401 -> ``AuthExpired`` (never retried); 429 after the retries
    -> ``RateLimited``; 5xx and transport errors after the retries ->
    ``ProviderUnavailable``; a ``Retry-After`` longer than ``max_retry_wait_s`` ->
    ``RateLimited(retry_after)`` at once, without sleeping. Every other status (2xx, 3xx
    with ``follow_redirects=False``, 403, 404, ...) is returned as-is.

    Rate limits (see ``limiter_for``): ``rate_limit_per_s`` gives every host its own token
    bucket at that rate; ``host_rate_limits`` (see ``normalize_host_rate_limits``) sets
    another rate for single hosts or ``*.domain`` patterns; ``rate_limiter`` instead is
    one bucket shared by every host without an override. Neither: unlimited.

    ``timeout`` is per attempt; the caller's own deadline (the registry's per-call
    timeout) bounds the whole call by cancelling it, which is always safe here.

    The registry gives each provider its own client, so cookies a provider's host sets
    persist across that provider's calls (Beatport's login flow relies on that) and are
    never sent by another provider.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        provider_id: str,
        rate_limiter: RateLimiter | None = None,
        log: logging.Logger | None = None,
        max_retries: int = 3,
        max_retry_wait_s: float = 2.0,
        backoff_base_s: float = 0.25,
        default_timeout_s: float = 10.0,
        user_agent: str | None = None,
        clock: Clock | None = None,
        rate_limit_per_s: float | None = None,
        host_rate_limits: Mapping[str, float] | None = None,
        burst: int = 1,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if rate_limiter is not None and rate_limit_per_s is not None:
            raise ValueError("pass rate_limiter or rate_limit_per_s, not both")
        if rate_limit_per_s is not None and (
            isinstance(rate_limit_per_s, bool) or not rate_limit_per_s > 0  # also rejects NaN
        ):
            raise ValueError(f"rate_limit_per_s must be positive or None, not {rate_limit_per_s!r}")
        if burst < 1:
            raise ValueError(f"burst must be at least 1, not {burst!r}")
        self.client = client
        self.provider_id = provider_id
        self.rate_limiter = rate_limiter
        self.rate_limit_per_s = rate_limit_per_s
        self.host_rate_limits = normalize_host_rate_limits(host_rate_limits)
        self.burst = burst
        self.log = log or logging.getLogger(__name__)
        self.max_retries = max_retries
        self.max_retry_wait_s = max_retry_wait_s
        self.backoff_base_s = backoff_base_s
        self.default_timeout_s = default_timeout_s
        self.user_agent = user_agent or default_user_agent()
        self._clock: Clock = clock or SystemClock()
        self._cooldown_until: dict[str, float] = {}  # host -> clock.monotonic() deadline
        self._buckets: OrderedDict[str, RateLimiter | None] = OrderedDict()  # host -> bucket
        self._rng = random.Random()

    def limiter_for(self, url: str) -> RateLimiter | None:
        """The token bucket requests to ``url``'s host wait on; None means unlimited.

        Created on first use: a ``host_rate_limits`` match gets its own bucket at that rate;
        otherwise the shared ``rate_limiter`` if one was given, else a bucket of the host's
        own at ``rate_limit_per_s``.
        """
        host = _host_name(url)
        try:
            limiter = self._buckets[host]
        except KeyError:
            pass
        else:
            self._buckets.move_to_end(host)
            return limiter
        override = host_rate_for(host, self.host_rate_limits)
        if override is not None:
            limiter = self._bucket(override)
        elif self.rate_limiter is not None:
            limiter = self.rate_limiter  # the caller's: always asked, even if unlimited
        elif self.rate_limit_per_s is not None:
            limiter = self._bucket(self.rate_limit_per_s)
        else:
            limiter = None
        self._buckets[host] = limiter
        while len(self._buckets) > MAX_HOST_BUCKETS:
            self._buckets.popitem(last=False)
        return limiter

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        data: Mapping[str, Any] | str | bytes | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response:
        method = method.upper()
        where = f"{method} {redact_url(url)}"
        host = _host_key(url)
        limiter = self.limiter_for(url)
        send_headers = httpx.Headers(headers)
        if "user-agent" not in send_headers:
            send_headers["User-Agent"] = self.user_agent
        # httpx deprecates raw text or bytes in ``data=``: they are the request body.
        content = data if isinstance(data, str | bytes) else None
        form = None if isinstance(data, str | bytes) else data
        attempt = 0
        while True:
            await self._respect_cooldown(host, where)
            if limiter is not None:
                await limiter.acquire()
            started = self._clock.monotonic()
            try:
                resp = await self.client.request(
                    method,
                    url,
                    params=params,
                    headers=send_headers,
                    json=json,
                    data=form,
                    content=content,
                    timeout=self.default_timeout_s if timeout is None else timeout,
                    follow_redirects=follow_redirects,
                )
            except (httpx.UnsupportedProtocol, httpx.LocalProtocolError) as exc:
                # Deterministic local errors (bad scheme, invalid header): a retry cannot help.
                raise ProviderUnavailable(
                    f"{self.provider_id}: {where}: {type(exc).__name__}"
                ) from exc
            except httpx.TransportError as exc:
                if attempt >= self.max_retries:
                    self.log.info(
                        "%s: %s failed after %d attempts (%s)",
                        self.provider_id,
                        where,
                        attempt + 1,
                        type(exc).__name__,
                    )
                    raise ProviderUnavailable(
                        f"{self.provider_id}: {where}: {type(exc).__name__}"
                        f" after {attempt + 1} attempts"
                    ) from exc
                wait = self._backoff(attempt)
                attempt += 1
                self.log.debug(
                    "%s: %s: %s, retry %d/%d in %.2fs",
                    self.provider_id,
                    where,
                    type(exc).__name__,
                    attempt,
                    self.max_retries,
                    wait,
                )
                await self._clock.sleep(wait)
                continue
            except httpx.HTTPError as exc:
                # An undecodable body or a redirect loop: the backend answered garbage.
                raise ProviderUnavailable(
                    f"{self.provider_id}: {where}: {type(exc).__name__}"
                ) from exc

            status = resp.status_code
            self.log.debug(
                "%s: %s -> %d in %.0f ms",
                self.provider_id,
                where,
                status,
                (self._clock.monotonic() - started) * 1000,
            )
            if status == 401:
                raise AuthExpired(f"{self.provider_id}: {where} -> 401")
            if status in RETRY_STATUSES:
                retry_after = parse_retry_after(
                    resp.headers.get("Retry-After"), now=self._clock.time()
                )
                await resp.aclose()
                if retry_after is not None and retry_after > self.max_retry_wait_s:
                    self._start_cooldown(host, retry_after)
                    self.log.info(
                        "%s: %s -> %d, Retry-After %.0fs is too long to wait",
                        self.provider_id,
                        where,
                        status,
                        retry_after,
                    )
                    raise RateLimited(
                        retry_after,
                        f"{self.provider_id}: {where} -> {status}, retry after {retry_after:.0f}s",
                    )
                if attempt >= self.max_retries:
                    self.log.info(
                        "%s: %s -> %d after %d attempts",
                        self.provider_id,
                        where,
                        status,
                        attempt + 1,
                    )
                    reason = f"{self.provider_id}: {where} -> {status} after {attempt + 1} attempts"
                    if status == 429:
                        raise RateLimited(retry_after, reason)
                    raise ProviderUnavailable(reason)
                attempt += 1
                if retry_after is not None:
                    # The server named the wait: the host's cooldown makes this call and
                    # any concurrent one to the same host wait it out before the next try.
                    self._start_cooldown(host, retry_after)
                    wait = retry_after
                else:
                    wait = self._backoff(attempt - 1)
                self.log.debug(
                    "%s: %s -> %d, retry %d/%d in %.2fs",
                    self.provider_id,
                    where,
                    status,
                    attempt,
                    self.max_retries,
                    wait,
                )
                if retry_after is None:
                    await self._clock.sleep(wait)
                continue
            if status >= 500:
                raise ProviderUnavailable(f"{self.provider_id}: {where} -> {status}")
            return resp

    async def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response:
        return await self.request(
            "GET",
            url,
            params=params,
            headers=headers,
            timeout=timeout,
            follow_redirects=follow_redirects,
        )

    async def post(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        data: Mapping[str, Any] | str | bytes | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response:
        return await self.request(
            "POST",
            url,
            params=params,
            headers=headers,
            json=json,
            data=data,
            timeout=timeout,
            follow_redirects=follow_redirects,
        )

    def cooldown_remaining(self, url: str) -> float:
        """Seconds until calls to ``url``'s host are allowed again (0 when not cooling down)."""
        until = self._cooldown_until.get(_host_key(url))
        return 0.0 if until is None else max(0.0, until - self._clock.monotonic())

    # -- internals -------------------------------------------------------------------------

    def _bucket(self, rate_per_s: float) -> RateLimiter | None:
        limiter = RateLimiter(rate_per_s, burst=self.burst, clock=self._clock)
        return None if limiter.unlimited else limiter

    def _backoff(self, attempt: int) -> float:
        delay = self.backoff_base_s * 2.0**attempt
        # Small jitter so callers that failed together do not retry in lockstep.
        delay += delay * 0.25 * self._rng.random()
        return min(delay, self.max_retry_wait_s)

    def _start_cooldown(self, host: str, seconds: float) -> None:
        if seconds <= 0:
            return
        until = self._clock.monotonic() + seconds
        if until > self._cooldown_until.get(host, -math.inf):
            self._cooldown_until[host] = until

    async def _respect_cooldown(self, host: str, where: str) -> None:
        until = self._cooldown_until.get(host)
        if until is None:
            return
        remaining = until - self._clock.monotonic()
        if remaining <= 0:
            del self._cooldown_until[host]
            return
        if remaining > self.max_retry_wait_s:
            raise RateLimited(
                remaining,
                f"{self.provider_id}: {where}: host cooling down for {remaining:.0f}s",
            )
        # One sleep, no re-check: see RateLimiter for why (coarse monotonic clocks).
        await self._clock.sleep(remaining)


def make_shared_client(*, timeout_s: float = 10.0, max_connections: int = 32) -> httpx.AsyncClient:
    """An ``httpx.AsyncClient`` as the hub uses them: HTTP/1.1 (no h2 dependency), pooled
    keep-alive connections, and proxy and CA settings from the environment (``trust_env``).

    The provider registry calls it once per provider (its ``http_factory``) and wraps the
    client in that provider's ``ProviderHttpClient``, so providers never share a cookie
    jar or a connection pool. The caller owns the client and closes it (``aclose``).
    """
    if max_connections < 1:
        raise ValueError("max_connections must be >= 1")
    return httpx.AsyncClient(
        http1=True,
        http2=False,
        timeout=httpx.Timeout(timeout_s, connect=min(timeout_s, 5.0)),
        limits=httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=min(max_connections, 16),
            keepalive_expiry=30.0,
        ),
        trust_env=True,
        follow_redirects=True,
        headers={"User-Agent": default_user_agent()},
    )
