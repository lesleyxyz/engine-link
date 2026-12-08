from __future__ import annotations

import asyncio
import email.utils
import inspect
import logging
import math
import time
import warnings
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime

import httpx
import pytest
import respx

import hub.providers.http as http_module
from hub import __version__
from hub.providers.base import AuthExpired, ProviderHttp, ProviderUnavailable, RateLimited
from hub.providers.http import (
    MAX_RETRY_AFTER_S,
    ProviderHttpClient,
    RateLimiter,
    host_rate_for,
    make_shared_client,
    normalize_host_rate_limits,
    parse_retry_after,
    redact_url,
)
from tests.fakes import FakeClock

API = "https://api.test"


async def settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0)


class RecordingClock(FakeClock):
    """FakeClock (sleeps advance time at once) that remembers every sleep."""

    def __init__(self) -> None:
        super().__init__()
        self.sleeps: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        await super().sleep(seconds)


class ManualClock:
    """A clock whose sleeps only end when the test advances it, so waiting is observable."""

    def __init__(self) -> None:
        self.mono = 100.0
        self.epoch = 1_800_000_000.0
        self.sleeps: list[float] = []
        self._sleepers: list[tuple[float, asyncio.Future[None]]] = []

    def now(self) -> datetime:
        return datetime.fromtimestamp(self.epoch, UTC)

    def time(self) -> float:
        return self.epoch

    def monotonic(self) -> float:
        return self.mono

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._sleepers.append((self.mono + seconds, fut))
        try:
            await fut
        finally:
            self._sleepers = [(w, f) for w, f in self._sleepers if f is not fut]

    @property
    def sleeping(self) -> int:
        return len(self._sleepers)

    async def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.epoch += seconds
        for when, fut in list(self._sleepers):
            if when <= self.mono + 1e-9 and not fut.done():
                fut.set_result(None)
        await settle()


class CountingLimiter(RateLimiter):
    def __init__(self) -> None:
        super().__init__(None)
        self.acquired = 0

    async def acquire(self) -> None:
        self.acquired += 1


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient() as c:
        yield c


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as r:
        yield r


def make_http(
    client: httpx.AsyncClient, clock: object | None = None, **kw: object
) -> ProviderHttpClient:
    kw.setdefault("backoff_base_s", 0.01)
    return ProviderHttpClient(
        client,
        provider_id="test",
        clock=clock or RecordingClock(),  # type: ignore[arg-type]
        **kw,  # type: ignore[arg-type]
    )


# -- RateLimiter ---------------------------------------------------------------------------


async def test_rate_limiter_unlimited_never_waits() -> None:
    clock = RecordingClock()
    limiter = RateLimiter(None, clock=clock)
    for _ in range(100):
        await limiter.acquire()
    assert limiter.unlimited
    assert clock.sleeps == []
    assert RateLimiter(math.inf, clock=clock).unlimited


async def test_rate_limiter_spaces_calls() -> None:
    clock = RecordingClock()
    limiter = RateLimiter(4.0, clock=clock)
    start = clock.monotonic()
    times = []
    for _ in range(4):
        await limiter.acquire()
        times.append(clock.monotonic() - start)
    assert times == pytest.approx([0.0, 0.25, 0.5, 0.75])


async def test_rate_limiter_burst_then_steady_rate_then_refill() -> None:
    clock = RecordingClock()
    limiter = RateLimiter(2.0, burst=3, clock=clock)
    start = clock.monotonic()
    times = []
    for _ in range(5):
        await limiter.acquire()
        times.append(clock.monotonic() - start)
    assert times == pytest.approx([0.0, 0.0, 0.0, 0.5, 1.0])
    clock.advance(10)  # idle: the bucket refills to `burst`, not beyond
    before = clock.monotonic()
    for _ in range(3):
        await limiter.acquire()
    assert clock.monotonic() == before
    await limiter.acquire()
    assert clock.monotonic() - before == pytest.approx(0.5)


async def test_rate_limiter_is_fifo_under_concurrency() -> None:
    clock = ManualClock()
    limiter = RateLimiter(2.0, clock=clock)
    done: list[tuple[int, float]] = []

    async def worker(i: int) -> None:
        await limiter.acquire()
        done.append((i, clock.monotonic()))

    tasks = []
    for i in range(4):
        tasks.append(asyncio.create_task(worker(i)))
        await settle()  # start them in a known order
    assert done == [(0, 100.0)]
    for _ in range(3):
        await clock.advance(0.5)
    await asyncio.gather(*tasks)
    assert done == [(0, 100.0), (1, 100.5), (2, 101.0), (3, 101.5)]


async def test_rate_limiter_cancelled_waiter_gives_its_turn_up() -> None:
    clock = ManualClock()
    limiter = RateLimiter(2.0, clock=clock)
    await limiter.acquire()  # t=100: the first token
    waiting = asyncio.create_task(limiter.acquire())
    await settle()
    later = asyncio.create_task(limiter.acquire())
    await settle()
    assert clock.sleeping == 1  # one waiter sleeps, the other queues behind it
    waiting.cancel()
    await settle()
    assert waiting.cancelled()
    # The queued waiter now owns the slot the cancelled one gave up: 0.5 s, not 1.0 s.
    assert clock.sleeps == [0.5, 0.5]
    await clock.advance(0.5)
    assert later.done()
    assert clock.monotonic() == pytest.approx(100.5)


@pytest.mark.parametrize("rate", [0, -1.0, math.nan])
def test_rate_limiter_rejects_bad_rates(rate: float) -> None:
    with pytest.raises(ValueError):
        RateLimiter(rate)


def test_rate_limiter_rejects_bad_burst() -> None:
    with pytest.raises(ValueError):
        RateLimiter(1.0, burst=0)


async def test_rate_limiter_waits_in_real_time_with_the_default_clock() -> None:
    limiter = RateLimiter(20.0)  # 50 ms apart
    t0 = time.perf_counter()
    for _ in range(3):
        await limiter.acquire()
    # Two intervals (100 ms). Windows' 15.6 ms monotonic clock can wake a sleep a tick
    # early and the start reading can be a tick stale; GCRA self-corrects the rest.
    assert time.perf_counter() - t0 >= 0.06


# -- ProviderHttpClient: success paths --------------------------------------------------


async def test_get_returns_the_response_with_default_user_agent(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(200, json={"ok": True}))
    resp = await make_http(client).get(f"{API}/x", params={"q": "daft punk", "n": 5})
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    sent = route.calls.last.request
    assert sent.headers["User-Agent"] == f"engine-link-hub/{__version__}"
    assert sent.url.params["q"] == "daft punk"
    assert sent.url.params["n"] == "5"


async def test_caller_user_agent_wins_and_custom_default(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    await make_http(client).get(f"{API}/x", headers={"user-agent": "Mine/1.0"})
    assert route.calls.last.request.headers.get_list("User-Agent") == ["Mine/1.0"]
    await make_http(client, user_agent="Hub-Test/2").get(f"{API}/x")
    assert route.calls.last.request.headers["User-Agent"] == "Hub-Test/2"


async def test_post_bodies(client: httpx.AsyncClient, router: respx.MockRouter) -> None:
    route = router.post(f"{API}/p").mock(return_value=httpx.Response(201))
    http = make_http(client)
    with warnings.catch_warnings():
        # Raw text or bytes must go out as content=, which httpx does not deprecate.
        warnings.simplefilter("error", DeprecationWarning)
        resp = await http.post(f"{API}/p", json={"a": 1})
        assert resp.status_code == 201
        assert route.calls.last.request.content == b'{"a":1}'
        await http.post(f"{API}/p", data={"user": "x", "n": "2"})
        sent = route.calls.last.request
        assert sent.headers["Content-Type"] == "application/x-www-form-urlencoded"
        assert sent.content == b"user=x&n=2"
        await http.post(f"{API}/p", data="raw text", headers={"Content-Type": "text/plain"})
        assert route.calls.last.request.content == b"raw text"
        await http.post(f"{API}/p", data=b"\x00\x01")
        assert route.calls.last.request.content == b"\x00\x01"


async def test_request_method_and_timeouts(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.route(method="PUT", url=f"{API}/r").mock(return_value=httpx.Response(204))
    http = make_http(client, default_timeout_s=7.0)
    assert (await http.request("put", f"{API}/r")).status_code == 204
    assert route.calls.last.request.extensions["timeout"]["read"] == 7.0
    await http.request("PUT", f"{API}/r", timeout=1.5)
    assert route.calls.last.request.extensions["timeout"]["read"] == 1.5


async def test_other_statuses_are_returned_as_is(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    http = make_http(client)
    for status in (400, 403, 404, 409, 418):
        route = router.get(f"{API}/s{status}").mock(return_value=httpx.Response(status))
        resp = await http.get(f"{API}/s{status}")
        assert resp.status_code == status
        assert route.call_count == 1  # never retried


async def test_redirects_follow_by_default_and_can_be_disabled(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/old").mock(
        return_value=httpx.Response(302, headers={"Location": f"{API}/new?code=abc"})
    )
    router.get(f"{API}/new").mock(return_value=httpx.Response(200, text="final"))
    http = make_http(client)
    assert (await http.get(f"{API}/old")).text == "final"
    resp = await http.get(f"{API}/old", follow_redirects=False)
    assert resp.status_code == 302
    assert resp.headers["Location"].endswith("code=abc")


async def test_every_attempt_takes_a_rate_limit_token(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(side_effect=[httpx.Response(503), httpx.Response(200)])
    limiter = CountingLimiter()
    resp = await make_http(client, rate_limiter=limiter).get(f"{API}/x")
    assert resp.status_code == 200
    assert limiter.acquired == 2


async def test_rate_limiter_spaces_real_requests(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    clock = RecordingClock()
    http = make_http(client, clock=clock, rate_limiter=RateLimiter(2.0, clock=clock))
    for _ in range(3):
        await http.get(f"{API}/x")
    assert clock.sleeps == pytest.approx([0.5, 0.5])


# -- retries, backoff and Retry-After ---------------------------------------------------


async def test_retry_then_success(client: httpx.AsyncClient, router: respx.MockRouter) -> None:
    route = router.get(f"{API}/x").mock(
        side_effect=[httpx.Response(503), httpx.Response(502), httpx.Response(200)]
    )
    clock = RecordingClock()
    resp = await make_http(client, clock=clock).get(f"{API}/x")
    assert resp.status_code == 200
    assert route.call_count == 3
    assert len(clock.sleeps) == 2


async def test_backoff_is_exponential_with_small_jitter(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(side_effect=[httpx.Response(504)] * 3 + [httpx.Response(200)])
    clock = RecordingClock()
    http = make_http(client, clock=clock, backoff_base_s=0.1, max_retry_wait_s=10.0)
    await http.get(f"{API}/x")
    assert len(clock.sleeps) == 3
    for wait, base in zip(clock.sleeps, (0.1, 0.2, 0.4), strict=True):
        assert base <= wait <= base * 1.25


async def test_backoff_never_exceeds_max_retry_wait(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(side_effect=[httpx.Response(503)] * 3 + [httpx.Response(200)])
    clock = RecordingClock()
    http = make_http(client, clock=clock, backoff_base_s=1.0, max_retry_wait_s=1.5)
    await http.get(f"{API}/x")
    assert max(clock.sleeps) <= 1.5
    assert clock.sleeps[1:] == [1.5, 1.5]


async def test_retry_after_zero_retries_at_once(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(
        side_effect=[httpx.Response(429, headers={"Retry-After": "0"}), httpx.Response(200)]
    )
    clock = RecordingClock()
    resp = await make_http(client, clock=clock).get(f"{API}/x")
    assert resp.status_code == 200
    assert route.call_count == 2
    assert clock.sleeps == []


async def test_short_retry_after_is_waited_out(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(
        side_effect=[httpx.Response(429, headers={"Retry-After": "1"}), httpx.Response(200)]
    )
    clock = RecordingClock()
    resp = await make_http(client, clock=clock, max_retry_wait_s=2.0).get(f"{API}/x")
    assert resp.status_code == 200
    assert clock.sleeps == [pytest.approx(1.0)]


async def test_long_retry_after_raises_rate_limited_without_sleeping(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "120"})
    )
    clock = RecordingClock()
    t0 = time.perf_counter()
    with pytest.raises(RateLimited) as exc:
        await make_http(client, clock=clock).get(f"{API}/x")
    assert exc.value.retry_after == 120.0
    assert route.call_count == 1
    assert clock.sleeps == []
    assert time.perf_counter() - t0 < 1.0


async def test_long_retry_after_on_503_is_rate_limited_too(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(return_value=httpx.Response(503, headers={"Retry-After": "300"}))
    with pytest.raises(RateLimited) as exc:
        await make_http(client).get(f"{API}/x")
    assert exc.value.retry_after == 300.0


async def test_retry_after_http_date(client: httpx.AsyncClient, router: respx.MockRouter) -> None:
    clock = RecordingClock()
    future = email.utils.formatdate(clock.time() + 3600, usegmt=True)
    past = email.utils.formatdate(clock.time() - 3600, usegmt=True)
    router.get(f"{API}/future").mock(
        return_value=httpx.Response(429, headers={"Retry-After": future})
    )
    # Another host: api.test is in cooldown after the first call.
    router.get("https://past.test/x").mock(
        side_effect=[httpx.Response(503, headers={"Retry-After": past}), httpx.Response(200)]
    )
    http = make_http(client, clock=clock)
    with pytest.raises(RateLimited) as exc:
        await http.get(f"{API}/future")
    assert exc.value.retry_after == pytest.approx(3600, abs=1)
    assert (await http.get("https://past.test/x")).status_code == 200
    assert clock.sleeps == []


async def test_429_after_the_retries_is_rate_limited(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "1"})
    )
    clock = RecordingClock()
    with pytest.raises(RateLimited) as exc:
        await make_http(client, clock=clock, max_retries=3).get(f"{API}/x")
    assert exc.value.retry_after == 1.0
    assert route.call_count == 4
    assert clock.sleeps == [pytest.approx(1.0)] * 3


async def test_429_without_retry_after_backs_off_then_is_rate_limited(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(429))
    clock = RecordingClock()
    with pytest.raises(RateLimited) as exc:
        await make_http(client, clock=clock, max_retries=2).get(f"{API}/x")
    assert exc.value.retry_after is None
    assert route.call_count == 3
    assert len(clock.sleeps) == 2


async def test_503_exhaustion_is_provider_unavailable(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(503))
    with pytest.raises(ProviderUnavailable) as exc:
        await make_http(client).get(f"{API}/x")
    assert route.call_count == 4  # first try + max_retries
    assert "503" in str(exc.value)


async def test_no_retries_when_max_retries_is_zero(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(502))
    with pytest.raises(ProviderUnavailable):
        await make_http(client, max_retries=0).get(f"{API}/x")
    assert route.call_count == 1


@pytest.mark.parametrize("status", [500, 501, 505])
async def test_other_5xx_are_unavailable_without_retry(
    client: httpx.AsyncClient, router: respx.MockRouter, status: int
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(status))
    with pytest.raises(ProviderUnavailable):
        await make_http(client).get(f"{API}/x")
    assert route.call_count == 1


async def test_401_is_auth_expired_without_retry(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(401))
    clock = RecordingClock()
    with pytest.raises(AuthExpired):
        await make_http(client, clock=clock).get(f"{API}/x")
    assert route.call_count == 1
    assert clock.sleeps == []


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("refused"),
        httpx.ConnectTimeout("slow connect"),
        httpx.ReadTimeout("slow read"),
        httpx.RemoteProtocolError("peer closed"),
        httpx.ProxyError("proxy down"),
    ],
)
async def test_transport_errors_are_retried_then_unavailable(
    client: httpx.AsyncClient, router: respx.MockRouter, error: Exception
) -> None:
    route = router.get(f"{API}/x").mock(side_effect=error)
    clock = RecordingClock()
    with pytest.raises(ProviderUnavailable) as exc:
        await make_http(client, clock=clock).get(f"{API}/x")
    assert route.call_count == 4
    assert len(clock.sleeps) == 3
    assert type(error).__name__ in str(exc.value)
    assert isinstance(exc.value.__cause__, httpx.TransportError)


async def test_transport_error_then_success(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(side_effect=[httpx.ReadTimeout("slow"), httpx.Response(200)])
    assert (await make_http(client).get(f"{API}/x")).status_code == 200


@pytest.mark.parametrize(
    "error", [httpx.UnsupportedProtocol("ftp"), httpx.LocalProtocolError("bad header")]
)
async def test_deterministic_local_errors_are_not_retried(
    client: httpx.AsyncClient, router: respx.MockRouter, error: Exception
) -> None:
    route = router.get(f"{API}/x").mock(side_effect=error)
    with pytest.raises(ProviderUnavailable):
        await make_http(client).get(f"{API}/x")
    assert route.call_count == 1


async def test_undecodable_body_is_unavailable(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    # A stream, so the bad body is only decoded when the client reads it.
    router.get(f"{API}/x").mock(
        return_value=httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=httpx.ByteStream(b"definitely not gzip"),
        )
    )
    with pytest.raises(ProviderUnavailable) as exc:
        await make_http(client).get(f"{API}/x")
    assert isinstance(exc.value.__cause__, httpx.DecodingError)


async def test_redirect_loop_is_unavailable(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/loop").mock(
        return_value=httpx.Response(302, headers={"Location": f"{API}/loop"})
    )
    with pytest.raises(ProviderUnavailable) as exc:
        await make_http(client).get(f"{API}/loop")
    assert isinstance(exc.value.__cause__, httpx.TooManyRedirects)


async def test_cancellation_during_backoff_propagates(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(503))
    clock = ManualClock()
    task = asyncio.create_task(make_http(client, clock=clock).get(f"{API}/x"))
    for _ in range(50):
        await asyncio.sleep(0.001)
        if clock.sleeping:
            break
    assert clock.sleeping == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert route.call_count == 1


# -- host cooldown ------------------------------------------------------------------------


async def test_short_cooldown_is_shared_by_concurrent_calls(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    route = router.get(f"{API}/x").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "1"}),
            httpx.Response(200),
            httpx.Response(200),
        ]
    )
    clock = ManualClock()
    http = make_http(client, clock=clock)
    first = asyncio.create_task(http.get(f"{API}/x"))
    for _ in range(50):
        await asyncio.sleep(0.001)
        if clock.sleeping:
            break
    assert http.cooldown_remaining(f"{API}/other-path") == pytest.approx(1.0)
    second = asyncio.create_task(http.get(f"{API}/x"))
    await settle()
    assert clock.sleeping == 2  # the second call waits instead of hitting the server
    assert route.call_count == 1
    await clock.advance(1.0)
    results = await asyncio.gather(first, second)
    assert [r.status_code for r in results] == [200, 200]
    assert route.call_count == 3


async def test_long_cooldown_fails_fast_per_host(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    limited = router.get(f"{API}/x").mock(
        side_effect=[httpx.Response(429, headers={"Retry-After": "60"}), httpx.Response(200)]
    )
    other = router.get("https://img.test/a.jpg").mock(return_value=httpx.Response(200))
    clock = RecordingClock()
    http = make_http(client, clock=clock)
    with pytest.raises(RateLimited):
        await http.get(f"{API}/x")
    clock.advance(10)
    with pytest.raises(RateLimited) as exc:
        await http.get(f"{API}/x")
    assert exc.value.retry_after == pytest.approx(50.0)
    assert limited.call_count == 1  # the server was not asked again
    assert (await http.get("https://img.test/a.jpg")).status_code == 200
    assert other.call_count == 1
    assert http.cooldown_remaining("https://never-called.test/") == 0.0
    clock.advance(51)
    assert http.cooldown_remaining(f"{API}/x") == 0.0
    assert (await http.get(f"{API}/x")).status_code == 200
    assert clock.sleeps == []


# -- logging hygiene ----------------------------------------------------------------------


async def test_logs_and_errors_never_carry_secrets(
    client: httpx.AsyncClient, router: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="hub.providers.http")
    secrets = ["tok-AUTH-123", "COOKIE-456", "QS-789", "PW-000", "BODY-111"]
    router.get(f"{API}/flaky").mock(side_effect=[httpx.Response(503), httpx.Response(200)])
    router.get(f"{API}/down").mock(side_effect=httpx.ConnectError("refused tok-AUTH-123"))
    router.get(f"{API}/auth").mock(return_value=httpx.Response(401))
    # Another host: its cooldown must not turn the api.test calls into RateLimited.
    router.get("https://slow.test/x").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "99"})
    )
    router.post(f"{API}/login").mock(side_effect=[httpx.Response(502), httpx.Response(500)])
    headers = {"Authorization": "Bearer tok-AUTH-123", "Cookie": "sid=COOKIE-456"}
    http = make_http(client)
    errors: list[BaseException] = []

    await http.get(f"{API}/flaky?token=QS-789", headers=headers, params={"api_key": "QS-789"})
    urls = (
        f"{API}/down",
        f"{API}/auth",
        "https://slow.test/x?sig=QS-789",
        "https://u:PW-000@api.test/down",
    )
    for url in urls:
        with pytest.raises((ProviderUnavailable, AuthExpired, RateLimited)) as exc:
            await http.get(url, headers=headers, params={"api_key": "QS-789"})
        errors.append(exc.value)
    with pytest.raises(ProviderUnavailable) as exc:
        await http.post(f"{API}/login?code=QS-789", headers=headers, json={"pw": "BODY-111"})
    errors.append(exc.value)

    assert len(caplog.records) >= 8  # retries, failures and responses were all logged
    logged = "\n".join(
        f"{r.getMessage()} {r.exc_text or ''} {r.stack_info or ''}" for r in caplog.records
    )
    texts = logged + "\n" + "\n".join(str(e) for e in errors)
    for secret in secrets:
        assert secret not in texts
    assert "https://api.test/flaky" in logged  # but the useful part is there


# -- helpers ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        ("", None),
        ("   ", None),
        ("0", 0.0),
        ("120", 120.0),
        (" 7 ", 7.0),
        ("1.5", 1.5),
        ("-3", None),
        ("soon", None),
        ("1e3", None),
        ("99999999999", MAX_RETRY_AFTER_S),
    ],
)
def test_parse_retry_after_seconds(value: str | None, expected: float | None) -> None:
    assert parse_retry_after(value, now=0.0) == expected


def test_parse_retry_after_dates() -> None:
    now = 1_800_000_000.0
    assert parse_retry_after(email.utils.formatdate(now + 90, usegmt=True), now=now) == 90.0
    assert parse_retry_after(email.utils.formatdate(now - 90, usegmt=True), now=now) == 0.0
    # The obsolete "-0000" zone parses as a naive datetime; HTTP dates are GMT.
    naive = email.utils.formatdate(now + 30).rsplit(" ", 1)[0] + " -0000"
    assert parse_retry_after(naive, now=now) == pytest.approx(30.0)
    assert parse_retry_after("Wed, 99 Foo 2026 25:61:00 GMT", now=now) is None


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://api.test/v4/x?token=abc#frag", "https://api.test/v4/x"),
        ("https://user:pw@api.test:8443/a", "https://api.test:8443/a"),
        ("http://127.0.0.1:50020/download", "http://127.0.0.1:50020/download"),
        ("/relative/path?q=1", "/relative/path"),
        ("https://[::1", "<invalid url>"),
    ],
)
def test_redact_url(url: str, expected: str) -> None:
    assert redact_url(url) == expected


async def test_signatures_match_the_provider_http_protocol(client: httpx.AsyncClient) -> None:
    for name in ("request", "get", "post"):
        ours = inspect.signature(getattr(ProviderHttpClient, name)).parameters
        theirs = inspect.signature(getattr(ProviderHttp, name)).parameters
        assert [(p.name, p.kind, p.default) for p in ours.values()] == [
            (p.name, p.kind, p.default) for p in theirs.values()
        ]
    http: ProviderHttp = ProviderHttpClient(client, provider_id="t")
    assert http is not None


async def test_client_rejects_negative_retries(client: httpx.AsyncClient) -> None:
    with pytest.raises(ValueError):
        ProviderHttpClient(client, provider_id="t", max_retries=-1)


async def test_make_shared_client(router: respx.MockRouter) -> None:
    route = router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    client = make_shared_client(timeout_s=4.0, max_connections=8)
    try:
        assert isinstance(client, httpx.AsyncClient)
        assert client.trust_env is True
        assert client.follow_redirects is True
        assert client.timeout.read == 4.0
        assert client.timeout.connect == 4.0
        assert client.headers["User-Agent"] == f"engine-link-hub/{__version__}"
        # httpx internals (pinned by uv.lock): HTTP/1.1 only, the pool limits we asked for.
        pool = client._transport._pool  # type: ignore[attr-defined]
        assert (pool._http1, pool._http2) == (True, False)
        assert pool._max_connections == 8
        assert pool._max_keepalive_connections == 8
        resp = await ProviderHttpClient(client, provider_id="t").get(f"{API}/x")
        assert resp.status_code == 200
        assert route.calls.last.request.headers["User-Agent"].startswith("engine-link-hub/")
    finally:
        await client.aclose()
    async with make_shared_client() as default:
        assert default.timeout.connect == 5.0
        assert default.timeout.read == 10.0
        assert default._transport._pool._max_connections == 32  # type: ignore[attr-defined]
    with pytest.raises(ValueError):
        make_shared_client(max_connections=0)


# -- per-host rate limits -----------------------------------------------------------------


async def test_every_host_gets_its_own_bucket(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    router.get("https://img.test/a.jpg").mock(return_value=httpx.Response(200))
    clock = RecordingClock()
    http = make_http(client, clock=clock, rate_limit_per_s=2.0)
    await http.get(f"{API}/x")
    await http.get("https://img.test/a.jpg")  # another host: a full bucket of its own
    assert clock.sleeps == []
    await http.get(f"{API}/x")
    assert clock.sleeps == pytest.approx([0.5])
    await http.get("https://img.test/a.jpg")  # 0.5 s passed meanwhile: refilled
    assert clock.sleeps == pytest.approx([0.5])


async def test_a_slow_cdn_bucket_never_holds_up_the_api(
    client: httpx.AsyncClient, router: respx.MockRouter
) -> None:
    router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    cdn = router.get("https://img.test/a.jpg").mock(return_value=httpx.Response(200))
    clock = ManualClock()
    http = make_http(client, clock=clock, rate_limit_per_s=10.0, host_rate_limits={"img.test": 0.5})
    await http.get("https://img.test/a.jpg")
    waiting = asyncio.create_task(http.get("https://img.test/a.jpg"))
    for _ in range(50):
        await asyncio.sleep(0.001)
        if clock.sleeping:
            break
    assert clock.sleeps == [pytest.approx(2.0)]  # the CDN's next token is 2 s away
    assert (await http.get(f"{API}/x")).status_code == 200  # the API does not wait for it
    assert not waiting.done()
    await clock.advance(2.0)
    assert (await waiting).status_code == 200
    assert cdn.call_count == 2


async def test_burst_applies_per_host(client: httpx.AsyncClient, router: respx.MockRouter) -> None:
    router.get(f"{API}/x").mock(return_value=httpx.Response(200))
    router.get("https://img.test/a.jpg").mock(return_value=httpx.Response(200))
    clock = RecordingClock()
    http = make_http(client, clock=clock, rate_limit_per_s=1.0, burst=2)
    for url in (f"{API}/x", f"{API}/x", "https://img.test/a.jpg", "https://img.test/a.jpg"):
        await http.get(url)
    assert clock.sleeps == []
    await http.get(f"{API}/x")
    assert clock.sleeps == pytest.approx([1.0])


@pytest.mark.parametrize(
    ("url", "rate"),
    [
        ("https://api.test/v4/x", 2.0),  # no override: the provider's rate
        ("https://img.test/a.jpg", 20.0),
        ("https://IMG.test:8443/b.jpg", 20.0),  # case and port do not matter
        ("https://eu.cdn.test/c.jpg", 5.0),
        ("https://a.b.cdn.test/c.jpg", 5.0),
        ("https://x.fast.cdn.test/c.jpg", 50.0),  # the most specific pattern wins
        ("https://cdn.test/c.jpg", 2.0),  # "*.cdn.test" is subdomains only
        ("https://notcdn.test/c.jpg", 2.0),
        ("http://[::1]:8080/x", 7.0),
    ],
)
async def test_host_rate_limits_exact_hosts_and_patterns(
    client: httpx.AsyncClient, url: str, rate: float
) -> None:
    limits = {"img.test": 20, "*.cdn.test": 5, "*.fast.cdn.test": 50, "[::1]": 7}
    http = make_http(client, rate_limit_per_s=2.0, host_rate_limits=limits)
    limiter = http.limiter_for(url)
    assert limiter is not None
    assert limiter.rate_per_s == rate
    assert http.limiter_for(url) is limiter  # one bucket per host, reused


async def test_unlimited_hosts_have_no_bucket(client: httpx.AsyncClient) -> None:
    assert make_http(client).limiter_for(f"{API}/x") is None
    http = make_http(client, rate_limit_per_s=2.0, host_rate_limits={"img.test": math.inf})
    assert http.limiter_for("https://img.test/a.jpg") is None
    assert http.limiter_for(f"{API}/x") is not None
    assert make_http(client, rate_limit_per_s=math.inf).limiter_for(f"{API}/x") is None


async def test_a_shared_rate_limiter_still_covers_every_host_without_an_override(
    client: httpx.AsyncClient,
) -> None:
    shared = RateLimiter(1.0)
    http = make_http(client, rate_limiter=shared, host_rate_limits={"img.test": 4})
    assert http.limiter_for(f"{API}/x") is shared
    assert http.limiter_for("https://other.test/") is shared
    own = http.limiter_for("https://img.test/a.jpg")
    assert own is not None and own is not shared
    assert own.rate_per_s == 4


@pytest.mark.parametrize(
    "limits",
    [
        {"": 1.0},
        {"*": 1.0},
        {"*.": 1.0},
        {"a*.test": 1.0},
        {"img.test/x": 1.0},
        {"img.test:8443": 1.0},
        {"*.[::1]": 1.0},
        {"user@img.test": 1.0},
        {"img test": 1.0},
        {"img.test": 0},
        {"img.test": -1.0},
        {"img.test": math.nan},
        {"img.test": True},
        {"img.test": "2"},
        {5: 1.0},
    ],
)
async def test_bad_host_rate_limits_are_rejected(
    client: httpx.AsyncClient, limits: dict[object, object]
) -> None:
    with pytest.raises(ValueError):
        make_http(client, host_rate_limits=limits)


@pytest.mark.parametrize(
    "kw",
    [
        {"rate_limit_per_s": 0},
        {"rate_limit_per_s": -1.0},
        {"rate_limit_per_s": math.nan},
        {"rate_limit_per_s": True},
        {"rate_limit_per_s": 1.0, "rate_limiter": RateLimiter(1.0)},
        {"rate_limit_per_s": 1.0, "burst": 0},
    ],
)
async def test_bad_rate_settings_are_rejected(
    client: httpx.AsyncClient, kw: dict[str, object]
) -> None:
    with pytest.raises(ValueError):
        make_http(client, **kw)


def test_normalize_and_match_host_rate_limits() -> None:
    limits = normalize_host_rate_limits(
        {" IMG.Test. ": 3, "*.CDN.test": 1.5, "[::1]": 2, "127.0.0.1": 9}
    )
    assert limits == {"img.test": 3.0, "*.cdn.test": 1.5, "::1": 2.0, "127.0.0.1": 9.0}
    assert normalize_host_rate_limits(None) == {}
    assert host_rate_for("img.test", limits) == 3.0
    assert host_rate_for("IMG.TEST.", limits) == 3.0
    assert host_rate_for("a.cdn.test", limits) == 1.5
    assert host_rate_for("cdn.test", limits) is None
    assert host_rate_for("127.0.0.1", limits) == 9.0
    assert host_rate_for("", limits) is None


@pytest.mark.parametrize("key", ["bücher.test", "xn--bcher-kva.test", "BÜCHER.test"])
async def test_international_host_names_match_in_either_spelling(
    client: httpx.AsyncClient, key: str
) -> None:
    http = make_http(client, rate_limit_per_s=1.0, host_rate_limits={key: 8, f"*.{key}": 4})
    for url, rate in (
        ("https://bücher.test/a", 8.0),
        ("https://xn--bcher-kva.test/a", 8.0),
        ("https://img.bücher.test/a", 4.0),
        ("https://img.xn--bcher-kva.test/a", 4.0),
    ):
        limiter = http.limiter_for(url)
        assert limiter is not None and limiter.rate_per_s == rate, url


async def test_the_bucket_table_is_bounded(
    client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(http_module, "MAX_HOST_BUCKETS", 3)
    http = make_http(client, rate_limit_per_s=1.0)
    first = http.limiter_for("https://h0.test/")
    for i in range(1, 6):
        http.limiter_for(f"https://h{i}.test/")
    assert len(http._buckets) == 3
    recent = http.limiter_for("https://h5.test/")
    assert http.limiter_for("https://h5.test/") is recent
    assert http.limiter_for("https://h0.test/") is not first  # dropped, then made afresh
