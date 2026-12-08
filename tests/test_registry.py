"""Provider registry (hub/core/registry.py): loading, provider contexts, ordering, the
circuit breaker, rate-limit backoff, cached typed calls, health and change notifications.

Real Database, Cache, TrackIndex, BackgroundTasks, SecretsStore and ThreadRunner on
tmp_path; fake providers are injected through ``factories`` (one test loads them through
patched entry points). Circuit and cache times run on a FakeClock; per-call timeouts are
real (asyncio), so they are kept short.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any, ClassVar

import httpx
import pytest
import respx

import hub.core.registry as registry_module
from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache, call_key
from hub.core.index import TrackIndex
from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    Node,
    NodePage,
    PageRequest,
    ProviderHealth,
    SearchPage,
    SearchQuery,
    Track,
    TrackFilter,
)
from hub.core.registry import (
    ENTRY_POINT_GROUP,
    CallResult,
    CircuitOpen,
    NotCapable,
    NotRunning,
    ProviderRegistry,
    ProviderSkipped,
)
from hub.core.runner import ThreadRunner
from hub.core.text import normalize_query
from hub.providers.base import (
    AuthExpired,
    BaseProvider,
    NotFound,
    Provider,
    ProviderConfig,
    ProviderContext,
    ProviderUnavailable,
    RateLimited,
)
from hub.providers.http import ProviderHttpClient
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore
from tests.fakes import FakeClock, sample_track

LOG = logging.getLogger("test.registry")
OK, DEGRADED, DOWN = HealthStatus.OK, HealthStatus.DEGRADED, HealthStatus.DOWN


# --------------------------------------------------------------------------------------
# Fake providers
# --------------------------------------------------------------------------------------


class FakeConfig(ProviderConfig):
    label: str = "default"


class FakeProvider(BaseProvider):
    """Scriptable provider. ``raises[op]`` is raised on every call of ``op``; ``delays``
    and ``gates`` hold calls up. Results carry the call count (``"<key>#<n>"``), so a test
    can tell a cached value from a refetched one."""

    id: ClassVar[str] = "fake"
    title: ClassVar[str] = "Fake"
    tag: ClassVar[str | None] = "FK"
    capabilities: ClassVar[frozenset[Capability]] = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    config_model: ClassVar[type[ProviderConfig]] = FakeConfig
    start_mode: ClassVar[str] = "ok"  # "ok" | "raise" | "hang" | "stubborn"
    release: ClassVar[asyncio.Event | None] = None  # lets a "stubborn" start finish
    instances: ClassVar[list[FakeProvider]] = []

    def __init__(self) -> None:
        super().__init__()
        self.calls: Counter[str] = Counter()
        self.raises: dict[str, BaseException] = {}
        self.delays: dict[str, float] = {}
        self.gates: dict[str, asyncio.Event] = {}
        self.page_ttl: float | None = None
        self.artwork_data: Any = None
        self.reported: ProviderHealth | BaseException | None = None
        self.health_delay = 0.0
        self.stopped = False
        if type(self) is not FakeProvider:  # the base class is shared by many tests
            type(self).instances.append(self)

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        mode = type(self).start_mode
        if mode == "raise":
            raise RuntimeError("start exploded")
        if mode == "hang":
            await asyncio.Event().wait()
        if mode == "stubborn":
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass  # ignores the registry's cancellation and keeps going
            release = type(self).release
            assert release is not None
            await release.wait()

    async def stop(self) -> None:
        self.stopped = True

    async def health(self) -> ProviderHealth:
        if self.health_delay:
            await asyncio.sleep(self.health_delay)
        if isinstance(self.reported, BaseException):
            raise self.reported
        if self.reported is not None:
            return self.reported
        return await super().health()

    async def _op(self, op: str) -> int:
        self.calls[op] += 1
        n = self.calls[op]
        gate = self.gates.get(op)
        if gate is not None:
            await gate.wait()
        delay = self.delays.get(op)
        if delay:
            await asyncio.sleep(delay)
        error = self.raises.get(op)
        if error is not None:
            raise error
        return n

    async def search(self, q: SearchQuery) -> SearchPage:
        n = await self._op("search")
        return SearchPage(
            tracks=[sample_track(self.id, f"{q.normalized}#{n}")], cache_ttl_s=self.page_ttl
        )

    async def browse_roots(self) -> list[Node]:
        n = await self._op("browse_roots")
        return [Node(provider=self.id, key="all", title=f"All #{n}", kind="playlist")]

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        n = await self._op("browse")
        return NodePage(
            tracks=[sample_track(self.id, f"{node_key}#{n}")],
            total_tracks=1,
            cache_ttl_s=self.page_ttl,
        )

    async def lookup(self, track_key: str) -> Track | None:
        n = await self._op("lookup")
        if track_key == "missing":
            return None
        if track_key == "gone":
            raise NotFound("no such track")
        return sample_track(self.id, track_key, title=f"Track {track_key} #{n}")

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        await self._op("artwork")
        if self.artwork_data is not None:
            data: bytes | None = self.artwork_data
            return data
        return b"img:" + ref.key.encode()


def provider_class(pid: Any, **attrs: Any) -> type[FakeProvider]:
    """A FakeProvider subclass with its own id, title and instance list."""
    title = pid.capitalize() if isinstance(pid, str) else "Odd"
    namespace = {"id": pid, "title": title, "instances": [], **attrs}
    return type(f"Fake_{title}", (FakeProvider,), namespace)


class EpGoodProvider(FakeProvider):
    id = "epgood"
    instances: ClassVar[list[FakeProvider]] = []


class EpAliasProvider(FakeProvider):
    id = "epalias"
    instances: ClassVar[list[FakeProvider]] = []


def running(reg: ProviderRegistry, pid: str) -> FakeProvider:
    provider = reg.get(pid)
    assert isinstance(provider, FakeProvider)
    return provider


def context(reg: ProviderRegistry, pid: str) -> ProviderContext:
    return running(reg, pid).ctx


def query(text: str, **kw: Any) -> SearchQuery:
    return SearchQuery(text=text, normalized=normalize_query(text), **kw)


def search_fn(text: str) -> Callable[[Provider], Any]:
    return lambda provider: provider.search(query(text))


async def eventually(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)


# --------------------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------------------


@dataclass
class Env:
    tmp_path: Path
    clock: FakeClock
    bg: BackgroundTasks
    cache: Cache
    index: TrackIndex
    secrets: SecretsStore
    runner: ThreadRunner
    clients: list[httpx.AsyncClient] = field(default_factory=list)
    registries: list[ProviderRegistry] = field(default_factory=list)

    def http_factory(self) -> httpx.AsyncClient:
        client = httpx.AsyncClient()
        self.clients.append(client)
        return client

    def make(
        self,
        factories: Mapping[str, Callable[[], Provider]] | None,
        *,
        providers: dict[str, dict[str, Any]] | None = None,
        priority: list[str] | None = None,
        cache: dict[str, Any] | None = None,
        **kw: Any,
    ) -> ProviderRegistry:
        config = HubConfig.model_validate(
            {
                "providers": providers or {},
                "search": {"provider_priority": priority or []},
                "cache": cache or {},
            }
        )
        reg = ProviderRegistry(
            config=config,
            cache=self.cache,
            index=self.index,
            secrets=self.secrets,
            http_factory=self.http_factory,
            runner=self.runner,
            clock=self.clock,
            background=self.bg,
            log=LOG,
            data_dir=self.tmp_path / "data",
            factories=factories,
            **kw,
        )
        self.registries.append(reg)
        return reg

    async def started(
        self, factories: Mapping[str, Callable[[], Provider]] | None, **kw: Any
    ) -> ProviderRegistry:
        reg = self.make(factories, **kw)
        await reg.start()
        return reg


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def bg() -> AsyncIterator[BackgroundTasks]:
    tasks = BackgroundTasks(LOG)
    try:
        yield tasks
    finally:
        await tasks.close(timeout=2.0)


@pytest.fixture
def runner() -> Iterator[ThreadRunner]:
    pool = ThreadRunner(max_workers=2)
    try:
        yield pool
    finally:
        pool.shutdown()


@pytest.fixture
async def env(
    tmp_path: Path, db: Database, bg: BackgroundTasks, runner: ThreadRunner
) -> AsyncIterator[Env]:
    clock = FakeClock()
    e = Env(
        tmp_path=tmp_path,
        clock=clock,
        bg=bg,
        cache=Cache(db, clock, bg, memory_items=64, stale_grace_s=100_000),
        index=TrackIndex(db, clock),
        secrets=SecretsStore(tmp_path / "secrets", use_keyring=False),
        runner=runner,
    )
    try:
        yield e
    finally:
        for reg in e.registries:
            await reg.stop()
        await bg.wait_idle(timeout=5.0)
        for client in e.clients:
            await client.aclose()


# --------------------------------------------------------------------------------------
# Loading
# --------------------------------------------------------------------------------------


async def test_start_skips_broken_providers_and_starts_the_rest(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)

    def broken_import() -> Provider:
        raise ImportError("No module named 'missing_dep'")

    crash = provider_class("crash", start_mode="raise")
    hang = provider_class("hang", start_mode="hang")
    badcfg = provider_class("badcfg")
    off = provider_class("off")
    reg = env.make(
        {
            "good": provider_class("good"),
            "broken": broken_import,
            "badcfg": badcfg,
            "off": off,
            "crash": crash,
            "hang": hang,
        },
        providers={"badcfg": {"label": 5, "typo": True}, "off": {"enabled": False}},
        start_timeout_s=0.3,
    )
    t0 = time.perf_counter()
    await reg.start()
    assert time.perf_counter() - t0 < 2.0  # the hanging start cost its timeout, no more

    assert reg.ids() == ["good"]
    skipped = reg.skipped()
    assert skipped["broken"] == "could not be created (ImportError)"
    assert skipped["badcfg"].startswith("invalid config: ")
    assert "typo: Extra inputs are not permitted" in skipped["badcfg"]
    assert "label: Input should be a valid string" in skipped["badcfg"]
    assert skipped["off"] == "disabled"
    assert skipped["crash"] == "start failed (RuntimeError)"
    assert skipped["hang"] == "start timed out after 0.3 s"
    assert set(skipped) == {"broken", "badcfg", "off", "crash", "hang"}
    assert reg.health("off") == ProviderHealth(status=DOWN, reason="disabled")
    assert reg.health("hang").reason == "start timed out after 0.3 s"
    assert reg.health("never-heard-of") == ProviderHealth(status=DOWN, reason="not running")

    # Failed starts are cleaned up: stopped again, their HTTP clients closed. Disabled and
    # misconfigured providers never got a client (nor an instance, for classes).
    assert crash.instances[0].stopped and hang.instances[0].stopped
    assert len(env.clients) == 3
    assert [c.is_closed for c in env.clients].count(True) == 2
    assert off.instances == [] and badcfg.instances == []

    summary = [r.getMessage() for r in caplog.records if "providers started" in r.getMessage()]
    assert len(summary) == 1
    line = summary[0]
    assert line.startswith("providers started: good; skipped: ")
    for part in (
        "broken (could not be created (ImportError))",
        "off (disabled)",
        "crash (start failed (RuntimeError))",
        "hang (start timed out after 0.3 s)",
        "badcfg (invalid config: ",
    ):
        assert part in line
    # The crash is logged with its traceback; the config errors without input values.
    assert any(r.exc_info and r.exc_info[0] is RuntimeError for r in caplog.records)
    assert any("invalid [providers.badcfg] section" in r.getMessage() for r in caplog.records)


async def test_a_start_that_ignores_cancellation_does_not_hold_up_the_others(env: Env) -> None:
    release = asyncio.Event()
    stubborn = provider_class("stubborn", start_mode="stubborn", release=release)
    reg = env.make({"stubborn": stubborn, "good": provider_class("good")}, start_timeout_s=0.2)
    t0 = time.perf_counter()
    await reg.start()
    assert time.perf_counter() - t0 < 1.5
    assert reg.ids() == ["good"]
    assert reg.skipped() == {"stubborn": "start timed out after 0.2 s"}
    assert stubborn.instances[0].stopped
    release.set()  # let the abandoned start finish
    await asyncio.sleep(0.01)


async def test_loads_providers_from_entry_points(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)
    eps = [
        EntryPoint("epgood", "tests.test_registry:EpGoodProvider", ENTRY_POINT_GROUP),
        EntryPoint("broken", "tests.no_such_module_xyz:Nope", ENTRY_POINT_GROUP),
        EntryPoint("renamed", "tests.test_registry:EpAliasProvider", ENTRY_POINT_GROUP),
        EntryPoint("epgood", "tests.test_registry:EpAliasProvider", ENTRY_POINT_GROUP),
    ]
    asked: list[dict[str, Any]] = []

    def fake_entry_points(**kw: Any) -> list[EntryPoint]:
        asked.append(kw)
        return eps

    monkeypatch.setattr(registry_module, "entry_points", fake_entry_points)
    reg = await env.started(None)

    assert asked == [{"group": ENTRY_POINT_GROUP}]
    assert reg.ids() == ["epalias", "epgood"]
    assert isinstance(reg.get("epgood"), EpGoodProvider)
    assert reg.skipped() == {"broken": "import failed (ModuleNotFoundError)"}
    assert "entry point 'renamed' declares id 'epalias'" in caplog.text
    assert "duplicate provider entry point 'epgood'" in caplog.text
    assert any(
        r.exc_info and issubclass(r.exc_info[0], ModuleNotFoundError) for r in caplog.records
    )


async def test_invalid_reserved_and_duplicate_ids_are_skipped(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)
    reg = await env.started(
        {
            "bad": provider_class("Bad-Id"),
            "nonstr": provider_class(42),
            "hubby": provider_class("hub"),
            "one": provider_class("dup"),
            "two": provider_class("dup"),
        }
    )
    assert reg.ids() == ["dup"]
    assert reg.title("dup") == "Dup"
    text = caplog.text
    assert "bad (invalid provider id 'Bad-Id')" in text
    assert "nonstr (invalid provider id 42)" in text
    assert "hubby (reserved provider id 'hub')" in text
    assert "two (duplicate provider id 'dup')" in text
    assert "entry point 'one' declares id 'dup'" in text


async def test_invalid_rates_and_timeouts_skip_the_provider(env: Env) -> None:
    reg = await env.started(
        {
            "zero": provider_class("zero"),
            "nanrate": provider_class("nanrate"),
            "badtimeout": provider_class("badtimeout"),
            "badop": provider_class("badop", op_timeouts_s={"search": -1}),
            "badhost": provider_class("badhost", host_rate_limits={"bad host/x": 1.0}),
            "badclass": provider_class("badclass", default_timeout_s=0),
            "fine": provider_class("fine"),
        },
        providers={
            "zero": {"rate_limit_per_s": 0},
            "nanrate": {"rate_limit_per_s": float("nan")},
            "badtimeout": {"timeout_s": -2},
        },
    )
    assert reg.ids() == ["fine"]
    reasons = reg.skipped()
    assert set(reasons) == {"zero", "nanrate", "badtimeout", "badop", "badhost", "badclass"}
    assert all(reason.startswith("invalid settings: ") for reason in reasons.values())


async def test_factories_may_be_functions_that_return_instances(env: Env) -> None:
    cls = provider_class("inst")
    reg = await env.started({"inst": lambda: cls()})
    assert reg.ids() == ["inst"]
    assert isinstance(reg.get("inst"), cls)
    assert (await reg.search("inst", query("x"), budget_s=1)).state == "fetched"


async def test_no_providers_at_all_is_fine(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)
    reg = await env.started({})
    assert reg.ids() == [] and reg.skipped() == {} and reg.all_health() == {}
    assert "providers started: none; skipped: none" in caplog.text
    assert (await reg.browse_roots("local", budget_s=1)).state == "skipped"
    await reg.refresh_health()


async def test_a_config_section_for_no_installed_provider_is_reported(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)
    reg = await env.started(
        {"beatport": provider_class("beatport")},
        providers={"beatprot": {"auth": "password"}, "beatport": {}},
    )
    assert reg.ids() == ["beatport"]
    assert "[providers.beatprot] in the config matches no installed provider" in caplog.text
    assert "[providers.beatport]" not in caplog.text


async def test_start_and_stop_run_once(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    await reg.start()
    assert len(env.clients) == 1
    await reg.stop()
    await reg.stop()
    await reg.start()  # a stopped registry stays stopped
    assert reg.ids() == []


async def test_constructor_rejects_nonsense(env: Env) -> None:
    for kw in (
        {"failure_threshold": 0},
        {"cooldown_s": 0},
        {"cooldown_s": 10, "max_cooldown_s": 5},
        {"start_timeout_s": 0},
    ):
        with pytest.raises(ValueError):
            env.make({}, **kw)


# --------------------------------------------------------------------------------------
# The context each provider gets
# --------------------------------------------------------------------------------------


async def test_provider_context_services_work(env: Env) -> None:
    cls = provider_class(
        "ctxp", default_rate_limit_per_s=3.0, host_rate_limits={"img.test": 20, "*.cdn.test": 5}
    )
    reg = await env.started({"ctxp": cls}, providers={"ctxp": {"label": "hello"}})
    ctx = context(reg, "ctxp")

    assert ctx.provider_id == "ctxp"
    assert isinstance(ctx.config, FakeConfig) and ctx.config.label == "hello"
    assert ctx.clock is env.clock
    assert ctx.log.name == "hub.providers.ctxp"
    assert ctx.run_sync is env.runner
    assert ctx.data_dir == env.tmp_path / "data" / "providers" / "ctxp"
    assert await asyncio.to_thread(ctx.data_dir.is_dir)

    # Namespaced cache, persisted under "p:<id>".
    await ctx.cache.set("state", {"n": 1})
    assert await ctx.cache.get("state") == {"n": 1}
    assert await ctx.cache.keys() == ["state"]
    assert await env.cache.keys("p:ctxp") == ["state"]

    # Track index view, also handed out to resolvers.
    await ctx.index.upsert([sample_track("ctxp", "t1", title="Hello World")])
    assert [t.key for t in await ctx.index.search("hello")] == ["t1"]
    view = reg.index_view("ctxp")
    assert view is not None and await view.count() == 1
    assert reg.index_view("nope") is None

    # Secrets view: names are prefixed with the provider id.
    await ctx.secrets.set("token", "s3cret")
    assert await ctx.secrets.get("token") == "s3cret"
    raw = await asyncio.to_thread((env.tmp_path / "secrets" / "secrets.json").read_text)
    assert json.loads(raw) == {"ctxp.token": "s3cret"}

    # The thread-pool runner.
    assert await ctx.run_sync(threading.get_ident, timeout=5) != threading.get_ident()

    # HTTP: per-host buckets at the class default, with the class's host overrides.
    http = ctx.http
    assert isinstance(http, ProviderHttpClient)
    assert http.provider_id == "ctxp"
    assert http.client is env.clients[0]
    for url, rate in (
        ("https://api.test/x", 3.0),
        ("https://img.test/a.jpg", 20.0),
        ("https://eu.cdn.test/a.jpg", 5.0),
    ):
        limiter = http.limiter_for(url)
        assert limiter is not None and limiter.rate_per_s == rate
    assert ctx.spawn is not None and ctx.notify_changed is not None


async def test_config_rate_limit_wins_over_the_class_default(env: Env) -> None:
    reg = await env.started(
        {
            "a": provider_class("a", default_rate_limit_per_s=2.0),
            "b": provider_class("b", default_rate_limit_per_s=2.0),
            "c": provider_class("c"),
        },
        providers={"a": {"rate_limit_per_s": 4}},
    )

    def rate(pid: str) -> float | None:
        http = context(reg, pid).http
        assert isinstance(http, ProviderHttpClient)
        limiter = http.limiter_for("https://api.test/")
        return None if limiter is None else limiter.rate_per_s

    assert (rate("a"), rate("b"), rate("c")) == (4.0, 2.0, None)


async def test_each_provider_gets_its_own_http_client(env: Env) -> None:
    reg = await env.started(
        {"a": provider_class("a"), "b": provider_class("b"), "off": provider_class("off")},
        providers={"off": {"enabled": False}},
    )
    assert len(env.clients) == 2  # none for the disabled provider
    http_a, http_b = context(reg, "a").http, context(reg, "b").http
    assert isinstance(http_a, ProviderHttpClient) and isinstance(http_b, ProviderHttpClient)
    assert http_a.client is not http_b.client
    with respx.mock(assert_all_called=False) as router:
        router.get("https://cookie.test/login").mock(
            return_value=httpx.Response(200, headers={"Set-Cookie": "sid=abc; Path=/"})
        )
        me = router.get("https://cookie.test/me").mock(return_value=httpx.Response(200))
        await http_a.get("https://cookie.test/login")
        await http_b.get("https://cookie.test/me")
        assert "cookie" not in me.calls.last.request.headers  # b never sees a's cookies
        await http_a.get("https://cookie.test/me")
        assert me.calls.last.request.headers["cookie"] == "sid=abc"
    await reg.stop()
    assert all(client.is_closed for client in env.clients)


async def test_spawn_names_tracks_and_cancels_provider_tasks(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOG.name)
    reg = await env.started({"fake": FakeProvider})
    ctx = context(reg, "fake")
    assert ctx.spawn is not None
    began = asyncio.Event()

    async def forever() -> None:
        began.set()
        await asyncio.Event().wait()

    async def boom() -> None:
        raise RuntimeError("spawned failure")

    task = ctx.spawn(forever(), name="refresh")
    assert task.get_name() == "fake: refresh"
    await began.wait()
    failing = ctx.spawn(boom())
    assert failing.get_name().startswith("fake: ") and failing.get_name().endswith("boom")
    await asyncio.wait({failing})
    assert failing.exception() is None  # BackgroundTasks logs it, never raises it
    assert f"background task {failing.get_name()!r} failed" in caplog.text
    assert "RuntimeError: spawned failure" in caplog.text
    with pytest.raises(TypeError):
        ctx.spawn(lambda: None)  # type: ignore[arg-type]
    assert not task.done()
    await reg.stop()
    assert task.cancelled()  # stopping the provider cancels what it spawned


# --------------------------------------------------------------------------------------
# Order, capabilities and introspection
# --------------------------------------------------------------------------------------


async def test_ids_follow_search_priority_then_alphabetical_order(env: Env) -> None:
    factories = {
        "d": provider_class("d"),
        "a": provider_class("a", tag=None),
        "c": provider_class("c", tag=""),
        "b": provider_class("b", capabilities=frozenset({Capability.BROWSE})),
    }
    reg = await env.started(factories, priority=["c", "zz", "a", "c"])
    assert reg.ids() == ["c", "a", "b", "d"]
    assert [reg.priority(pid) for pid in reg.ids()] == [0, 1, 2, 3]
    assert reg.priority("zz") == 4  # unknown providers rank last
    assert reg.with_capability(Capability.SEARCH) == ["c", "a", "d"]
    assert reg.with_capability(Capability.BROWSE) == ["c", "a", "b", "d"]
    assert reg.has("b", Capability.BROWSE) and not reg.has("b", Capability.SEARCH)
    assert reg.has("b", "browse")  # type: ignore[arg-type]
    assert not reg.has("zz", Capability.BROWSE)
    assert (reg.title("d"), reg.title("zz")) == ("D", "zz")
    assert (reg.tag("d"), reg.tag("a"), reg.tag("c"), reg.tag("zz")) == ("FK", None, None, None)
    assert isinstance(reg.get("d"), factories["d"])
    assert reg.get("zz") is None
    assert list(reg.all_health()) == ["c", "a", "b", "d"]
    assert all(h.status == OK for h in reg.all_health().values())


async def test_capability_gating(env: Env) -> None:
    reg = await env.started(
        {"bo": provider_class("bo", capabilities=frozenset({Capability.BROWSE}))}
    )
    provider = running(reg, "bo")
    result = await reg.search("bo", query("daft punk"), budget_s=1)
    assert result == CallResult("bo", None, "skipped", "not capable")
    assert not result.has_value
    assert (await reg.lookup("bo", "k", budget_s=1)).error == "not capable"
    assert await env.cache.keys("call:bo:search") == []  # the cache was not touched
    with pytest.raises(NotCapable) as exc:
        await reg.call("bo", "search", search_fn("x"))
    assert isinstance(exc.value, ProviderUnavailable)
    assert provider.calls["search"] == 0
    assert await reg.artwork("bo", ArtworkRef(provider="bo", key="k"), timeout_s=1) is None
    assert provider.calls["artwork"] == 0
    # Operation names without a capability are not gated.
    assert await reg.call("bo", "custom", lambda p: asyncio.sleep(0, result=42)) == 42
    assert (await reg.browse_roots("bo", budget_s=1)).state == "fetched"


# --------------------------------------------------------------------------------------
# Cached typed calls
# --------------------------------------------------------------------------------------


async def test_search_is_cached_by_normalized_arguments(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")
    filters = [
        TrackFilter(field="genre", values=["House", "Disco"]),
        TrackFilter(field="bpm", values=["120"]),
    ]
    first = await reg.search("fake", query("Daft  Punk", limit=20, filters=filters), budget_s=1)
    assert first.state == "fetched" and first.has_value
    assert first.value is not None and first.value.tracks[0].key == "daft punk#1"

    # Same normalized text and the same filters in another order: a fresh hit.
    reordered = [
        TrackFilter(field="bpm", values=["120"]),
        TrackFilter(field="genre", values=["Disco", "House"]),
    ]
    again = await reg.search("fake", query("daft punk", limit=20, filters=reordered), budget_s=1)
    assert again.state == "fresh"
    assert again.value == first.value
    assert provider.calls["search"] == 1

    other = await reg.search("fake", query("daft punk", limit=30, filters=filters), budget_s=1)
    assert other.state == "fetched"
    assert provider.calls["search"] == 2

    expected = call_key(
        "search",
        {
            "q": "daft punk",
            "limit": 20,
            "filters": [["bpm", ["120"]], ["genre", ["Disco", "House"]]],
        },
    )
    assert expected in await env.cache.keys("call:fake:search")


async def test_a_stale_hit_returns_stale_and_refreshes_once(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, cache={"ttl_search_s": 100})
    provider = running(reg, "fake")
    assert (await reg.search("fake", query("daft"), budget_s=1)).state == "fetched"
    env.clock.advance(101)
    a, b = await asyncio.gather(
        reg.search("fake", query("daft"), budget_s=1),
        reg.search("fake", query("daft"), budget_s=1),
    )
    assert (a.state, b.state) == ("stale", "stale")
    assert a.value is not None and a.value.tracks[0].key == "daft#1"
    await env.bg.wait_idle(timeout=5)
    assert provider.calls["search"] == 2  # exactly one background refresh
    fresh = await reg.search("fake", query("daft"), budget_s=1)
    assert fresh.state == "fresh"
    assert fresh.value is not None and fresh.value.tracks[0].key == "daft#2"


async def test_a_budget_overrun_is_pending_and_the_cache_fills_later(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")
    gate = provider.gates["search"] = asyncio.Event()
    t0 = time.perf_counter()
    result = await reg.search("fake", query("slow"), budget_s=0.05)
    assert time.perf_counter() - t0 < 1.0
    assert result == CallResult("fake", None, "pending")
    gate.set()
    await env.bg.wait_idle(timeout=5)
    later = await reg.search("fake", query("slow"), budget_s=0.05)
    assert later.state == "fresh"
    assert later.value is not None and later.value.tracks[0].key == "slow#1"
    assert provider.calls["search"] == 1
    assert reg.health("fake").status == OK


async def test_cache_ttl_s_on_a_page_overrides_the_default(env: Env) -> None:
    reg = await env.started(
        {"fake": FakeProvider}, cache={"ttl_search_s": 1000, "ttl_library_s": 1000}
    )
    provider = running(reg, "fake")
    provider.page_ttl = 5
    await reg.search("fake", query("short"), budget_s=1)
    await reg.browse("fake", "short", PageRequest(), budget_s=1)
    provider.page_ttl = None
    await reg.search("fake", query("long"), budget_s=1)
    await reg.browse("fake", "long", PageRequest(), budget_s=1)
    env.clock.advance(6)
    assert (await reg.search("fake", query("short"), budget_s=1)).state == "stale"
    assert (await reg.browse("fake", "short", PageRequest(), budget_s=1)).state == "stale"
    assert (await reg.search("fake", query("long"), budget_s=1)).state == "fresh"
    assert (await reg.browse("fake", "long", PageRequest(), budget_s=1)).state == "fresh"


async def test_browse_roots_and_browse_round_trip_through_the_cache(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")
    roots = await reg.browse_roots("fake", budget_s=1)
    assert roots.state == "fetched"
    assert roots.value == [Node(provider="fake", key="all", title="All #1", kind="playlist")]
    assert await env.cache.keys("call:fake:browse_roots") == [call_key("browse_roots", {})]
    cached_roots = await reg.browse_roots("fake", budget_s=1)
    assert cached_roots.state == "fresh" and cached_roots.value == roots.value

    page = await reg.browse("fake", "all", PageRequest(offset=0, limit=10), budget_s=1)
    assert page.state == "fetched"
    assert isinstance(page.value, NodePage) and page.value.tracks[0].key == "all#1"
    key = call_key("browse", {"node": "all", "offset": 0, "limit": 10})
    assert await env.cache.keys("call:fake:browse") == [key]
    again = await reg.browse("fake", "all", PageRequest(offset=0, limit=10), budget_s=1)
    assert again.state == "fresh" and again.value == page.value
    next_page = await reg.browse("fake", "all", PageRequest(offset=10, limit=10), budget_s=1)
    assert next_page.state == "fetched"
    assert (provider.calls["browse_roots"], provider.calls["browse"]) == (1, 2)


async def test_lookup_caches_found_and_missing_tracks(env: Env) -> None:
    reg = await env.started(
        {"fake": FakeProvider}, cache={"ttl_lookup_s": 1000, "ttl_library_s": 100}
    )
    found = await reg.lookup("fake", "t1", budget_s=1)
    assert found.state == "fetched"
    assert isinstance(found.value, Track) and found.value.key == "t1"
    assert (await reg.lookup("fake", "t1", budget_s=1)).state == "fresh"
    missing = await reg.lookup("fake", "missing", budget_s=1)
    assert missing == CallResult("fake", None, "fetched")
    assert missing.has_value  # "no such track" is an answer
    gone = await reg.lookup("fake", "gone", budget_s=1)  # NotFound counts as None
    assert gone == CallResult("fake", None, "fetched")
    assert (await reg.lookup("fake", "gone", budget_s=1)).state == "fresh"
    env.clock.advance(101)  # past the miss TTL (ttl_library_s), not the found TTL
    assert (await reg.lookup("fake", "t1", budget_s=1)).state == "fresh"
    assert (await reg.lookup("fake", "missing", budget_s=1)).state == "stale"
    assert reg.health("fake").status == OK


async def test_invalidate_drops_browse_results_only(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")
    await reg.browse_roots("fake", budget_s=1)
    await reg.browse("fake", "all", PageRequest(offset=0, limit=10), budget_s=1)
    await reg.browse("fake", "all", PageRequest(offset=10, limit=10), budget_s=1)
    await reg.search("fake", query("q"), budget_s=1)
    await reg.lookup("fake", "t1", budget_s=1)
    await reg.invalidate("fake")
    assert await env.cache.keys("call:fake:browse_roots") == []
    assert await env.cache.keys("call:fake:browse") == []
    assert (await reg.browse_roots("fake", budget_s=1)).state == "fetched"
    assert provider.calls["browse_roots"] == 2
    assert (await reg.search("fake", query("q"), budget_s=1)).state == "fresh"
    assert (await reg.lookup("fake", "t1", budget_s=1)).state == "fresh"


async def test_a_provider_that_no_longer_runs_still_serves_its_cache(env: Env) -> None:
    first = await env.started({"fake": FakeProvider})
    await first.browse("fake", "all", PageRequest(), budget_s=1)
    await first.stop()
    second = await env.started({"fake": FakeProvider}, providers={"fake": {"enabled": False}})
    cached = await second.browse("fake", "all", PageRequest(), budget_s=1)
    assert cached.state == "fresh"
    assert cached.value is not None and cached.value.tracks[0].key == "all#1"
    nothing = await second.browse("fake", "elsewhere", PageRequest(), budget_s=1)
    assert nothing == CallResult("fake", None, "skipped", "not running")
    assert second.health("fake") == ProviderHealth(status=DOWN, reason="disabled")


# --------------------------------------------------------------------------------------
# Timeouts
# --------------------------------------------------------------------------------------


async def test_a_timeout_is_reported_and_counted(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, providers={"fake": {"timeout_s": 0.05}})
    provider = running(reg, "fake")
    provider.delays["search"] = 5.0
    t0 = time.perf_counter()
    result = await reg.search("fake", query("x"), budget_s=2)
    assert time.perf_counter() - t0 < 1.0
    assert result == CallResult("fake", None, "timeout", "timed out")
    health = reg.health("fake")
    assert health.status == DEGRADED
    assert health.reason is not None and "timed out after 0.05 s" in health.reason
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None and diagnostics["consecutive_failures"] == 1
    with pytest.raises(TimeoutError):  # TimeoutError stays TimeoutError
        await reg.call("fake", "search", search_fn("y"))


async def test_per_operation_timeouts(env: Env) -> None:
    slow = provider_class("slow", op_timeouts_s={"browse": 2.0})
    classdefault = provider_class("classdefault", default_timeout_s=0.05)
    reg = await env.started(
        {"slow": slow, "classdefault": classdefault}, providers={"slow": {"timeout_s": 0.05}}
    )
    provider = running(reg, "slow")
    provider.delays["search"] = provider.delays["browse"] = 0.2
    assert (await reg.search("slow", query("x"), budget_s=1)).state == "timeout"
    assert (await reg.browse("slow", "all", PageRequest(), budget_s=1)).state == "fetched"
    page = await reg.call("slow", "search", search_fn("z"), timeout_s=2.0)  # explicit wins
    assert page.tracks
    running(reg, "classdefault").delays["search"] = 0.2
    assert (await reg.search("classdefault", query("x"), budget_s=1)).state == "timeout"


async def test_a_spent_timeout_neither_calls_nor_counts(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    for spent in (0, -1.0):
        with pytest.raises(TimeoutError):
            await reg.call("fake", "search", search_fn("x"), timeout_s=spent)
    assert running(reg, "fake").calls["search"] == 0
    assert reg.health("fake").status == OK


# --------------------------------------------------------------------------------------
# Circuit breaker
# --------------------------------------------------------------------------------------


async def test_the_circuit_opens_after_the_threshold_and_serves_stale_cache(env: Env) -> None:
    reg = await env.started(
        {"fake": FakeProvider},
        cache={"ttl_search_s": 10},
        failure_threshold=2,
        cooldown_s=30,
        max_cooldown_s=100,
    )
    provider = running(reg, "fake")
    assert (await reg.search("fake", query("warm"), budget_s=1)).state == "fetched"
    provider.raises["search"] = ProviderUnavailable("backend down")

    first = await reg.search("fake", query("x1"), budget_s=1)
    assert first == CallResult("fake", None, "error", "unavailable: backend down")
    assert reg.health("fake").status == DEGRADED
    assert reg.available("fake")
    await reg.search("fake", query("x2"), budget_s=1)

    assert not reg.available("fake")
    health = reg.health("fake")
    assert health.status == DOWN
    assert health.reason is not None and health.reason.startswith("circuit open")
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None
    assert diagnostics["circuit"] == "open"
    assert diagnostics["consecutive_failures"] == 2
    assert diagnostics["open_until"] == pytest.approx(env.clock.time() + 30)

    calls = provider.calls["search"]
    skipped = await reg.search("fake", query("x3"), budget_s=1)
    assert skipped == CallResult("fake", None, "skipped", "circuit open")
    with pytest.raises(CircuitOpen) as exc:
        await reg.call("fake", "search", search_fn("x4"))
    assert str(exc.value) == "circuit open"
    assert isinstance(exc.value, ProviderUnavailable)
    assert isinstance(exc.value, ProviderSkipped)
    assert provider.calls["search"] == calls  # never called while open

    env.clock.advance(15)  # "warm" is stale now; the circuit is still open
    stale = await reg.search("fake", query("warm"), budget_s=1)
    assert stale.state == "stale"
    assert stale.value is not None and stale.value.tracks[0].key == "warm#1"
    await env.bg.wait_idle(timeout=5)
    assert provider.calls["search"] == calls  # no refresh while the circuit is open


async def test_half_open_lets_exactly_one_trial_through_and_success_closes(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=2, cooldown_s=30)
    provider = running(reg, "fake")
    provider.raises["search"] = ProviderUnavailable("backend down")
    for text in ("a", "b"):
        await reg.search("fake", query(text), budget_s=1)
    assert not reg.available("fake")
    env.clock.advance(29)
    assert not reg.available("fake")
    env.clock.advance(2)
    assert reg.available("fake")
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None and diagnostics["circuit"] == "half-open"
    assert reg.health("fake").status == DOWN  # until the trial succeeds

    del provider.raises["search"]
    gate = provider.gates["search"] = asyncio.Event()
    calls = provider.calls["search"]
    trial = asyncio.create_task(reg.search("fake", query("t1"), budget_s=5))
    await eventually(lambda: provider.calls["search"] == calls + 1)
    assert not reg.available("fake")  # the trial is in flight
    other = await reg.search("fake", query("t2"), budget_s=1)
    assert other == CallResult("fake", None, "skipped", "circuit open")
    assert provider.calls["search"] == calls + 1
    health = reg.health("fake")
    assert health.reason is not None and "trial call in progress" in health.reason

    gate.set()
    assert (await trial).state == "fetched"
    assert reg.available("fake")
    assert reg.health("fake").status == OK
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None
    assert diagnostics["circuit"] == "closed" and diagnostics["consecutive_failures"] == 0
    assert diagnostics["last_ok"] == env.clock.time()


async def test_a_failed_trial_reopens_with_a_doubled_capped_cooldown(env: Env) -> None:
    reg = await env.started(
        {"fake": FakeProvider}, failure_threshold=1, cooldown_s=10, max_cooldown_s=25
    )
    provider = running(reg, "fake")
    provider.raises["search"] = ProviderUnavailable("down")

    async def fail_and_wait(cooldown: float, label: str) -> None:
        result = await reg.search("fake", query(label), budget_s=1)
        assert result.state == "error"
        env.clock.advance(cooldown - 0.5)
        assert not reg.available("fake"), label
        env.clock.advance(1.0)
        assert reg.available("fake"), label

    await fail_and_wait(10, "first")  # opens for the base cooldown
    await fail_and_wait(20, "trial 1")  # the trial failed: doubled
    await fail_and_wait(25, "trial 2")  # doubled again, capped at max_cooldown_s
    await fail_and_wait(25, "trial 3")
    del provider.raises["search"]
    assert (await reg.search("fake", query("ok"), budget_s=1)).state == "fetched"
    provider.raises["search"] = ProviderUnavailable("down again")
    await fail_and_wait(10, "after a success")  # reset to the base cooldown


async def test_not_found_and_cancellation_release_the_trial(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=1, cooldown_s=10)
    provider = running(reg, "fake")
    provider.raises["browse"] = ProviderUnavailable("down")
    await reg.browse("fake", "a", PageRequest(), budget_s=1)
    env.clock.advance(11)
    provider.raises["browse"] = NotFound("no such node")
    result = await reg.browse("fake", "b", PageRequest(), budget_s=1)
    assert result == CallResult("fake", None, "error", "not found: no such node")
    assert reg.available("fake")  # still half-open: the next call is the trial
    del provider.raises["browse"]
    gate = provider.gates["browse"] = asyncio.Event()
    task = asyncio.create_task(reg.call("fake", "browse", lambda p: p.browse("c", PageRequest())))
    await eventually(lambda: not reg.available("fake"))
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert reg.available("fake")  # a cancelled trial frees the slot
    gate.set()
    assert (await reg.browse("fake", "d", PageRequest(), budget_s=1)).state == "fetched"
    assert reg.health("fake").status == OK


async def test_a_skipped_provider_still_lets_callers_join_a_fetch_in_flight(env: Env) -> None:
    # Late search results are collected by asking again for the same query: that must join
    # the fetch already running even when the provider is skipped meanwhile.
    reg = await env.started({"fake": FakeProvider}, failure_threshold=1, cooldown_s=60)
    provider = running(reg, "fake")
    gate = provider.gates["search"] = asyncio.Event()
    assert (await reg.search("fake", query("late"), budget_s=0.01)).state == "pending"
    provider.raises["browse"] = ProviderUnavailable("down")
    await reg.browse("fake", "x", PageRequest(), budget_s=1)  # opens the circuit
    assert not reg.available("fake")
    joined = asyncio.create_task(reg.search("fake", query("late"), budget_s=5))
    other = await reg.search("fake", query("new"), budget_s=1)
    assert other == CallResult("fake", None, "skipped", "circuit open")  # nothing to join
    gate.set()
    result = await joined
    assert result.state == "fetched"
    assert result.value is not None and result.value.tracks[0].key == "late#1"
    assert provider.calls["search"] == 1
    assert await env.cache.keys("call:fake:search") == [
        call_key("search", {"q": "late", "limit": 50, "filters": []})
    ]


# --------------------------------------------------------------------------------------
# Typed errors
# --------------------------------------------------------------------------------------


async def test_rate_limited_skips_until_retry_after(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=1)
    provider = running(reg, "fake")
    await reg.search("fake", query("warm"), budget_s=1)
    provider.raises["search"] = RateLimited(12)
    result = await reg.search("fake", query("a"), budget_s=1)
    assert result == CallResult("fake", None, "skipped", "rate limited")
    health = reg.health("fake")
    assert health.status == DEGRADED
    assert health.reason is not None and health.reason.startswith("rate limited")
    assert not reg.available("fake")
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None
    assert diagnostics["consecutive_failures"] == 0  # not a failure
    assert diagnostics["rate_limited_until"] == pytest.approx(env.clock.time() + 12)

    calls = provider.calls["search"]
    env.clock.advance(2)
    with pytest.raises(RateLimited) as exc:
        await reg.call("fake", "search", search_fn("b"))
    assert exc.value.retry_after == pytest.approx(10)
    assert provider.calls["search"] == calls
    # Cached values are still served while rate limited, without a refresh.
    assert (await reg.search("fake", query("warm"), budget_s=1)).state == "fresh"
    assert (await reg.search("fake", query("b"), budget_s=1)).error == "rate limited"

    env.clock.advance(10.1)
    assert reg.available("fake")
    del provider.raises["search"]
    assert (await reg.search("fake", query("c"), budget_s=1)).state == "fetched"
    assert reg.health("fake").status == OK

    provider.raises["search"] = RateLimited(None)  # no Retry-After: the 30 s default
    await reg.search("fake", query("d"), budget_s=1)
    env.clock.advance(29)
    assert not reg.available("fake")
    env.clock.advance(1.5)
    assert reg.available("fake")


async def test_auth_expired_degrades_health_without_tripping_the_circuit(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=2)
    provider = running(reg, "fake")
    provider.raises["search"] = AuthExpired("token expired")
    for n in range(4):
        result = await reg.search("fake", query(f"q{n}"), budget_s=1)
        assert result == CallResult("fake", None, "error", "auth expired: token expired")
    assert reg.available("fake")
    assert reg.health("fake").status == DEGRADED
    assert reg.health("fake").reason == "auth expired: token expired"
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None and diagnostics["consecutive_failures"] == 0
    del provider.raises["search"]
    assert (await reg.search("fake", query("ok"), budget_s=1)).state == "fetched"
    assert reg.health("fake") == ProviderHealth(
        status=OK, reason=None, checked_at=reg.health("fake").checked_at
    )
    assert reg.health("fake").reason is None


async def test_not_found_leaves_health_alone(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=1)
    provider = running(reg, "fake")
    provider.raises["browse"] = NotFound("no such node")
    for _ in range(3):
        result = await reg.browse("fake", "nope", PageRequest(), budget_s=1)
        assert result == CallResult("fake", None, "error", "not found: no such node")
    assert reg.health("fake").status == OK
    assert reg.available("fake")
    with pytest.raises(NotFound):
        await reg.call("fake", "browse", lambda p: p.browse("nope", PageRequest()))
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None and diagnostics["consecutive_failures"] == 0


async def test_provider_errors_pass_through_unchanged(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    error = ProviderUnavailable("backend down")
    running(reg, "fake").raises["search"] = error
    with pytest.raises(ProviderUnavailable) as exc:
        await reg.call("fake", "search", search_fn("x"))
    assert exc.value is error


async def test_an_unexpected_exception_becomes_provider_unavailable(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger=LOG.name)
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")
    provider.raises["search"] = ValueError("internal detail 42")
    with pytest.raises(ProviderUnavailable) as exc:
        await reg.call("fake", "search", search_fn("x"))
    assert str(exc.value) == "ValueError"
    assert isinstance(exc.value.__cause__, ValueError)
    assert any(r.exc_info and r.exc_info[0] is ValueError for r in caplog.records)
    assert "Traceback" in caplog.text

    result = await reg.search("fake", query("y"), budget_s=1)
    assert result == CallResult("fake", None, "error", "unavailable: ValueError")
    assert result.error is not None
    assert "internal detail" not in result.error and "Traceback" not in result.error
    diagnostics = reg.diagnostics("fake")
    assert diagnostics is not None and diagnostics["consecutive_failures"] == 2


async def test_failing_providers_never_disturb_a_healthy_one_under_load(env: Env) -> None:
    reg = await env.started(
        {pid: provider_class(pid) for pid in ("good", "down", "buggy")},
        failure_threshold=2,
        cooldown_s=60,
    )
    good, down, buggy = (running(reg, pid) for pid in ("good", "down", "buggy"))
    good.delays["search"] = 0.01
    down.raises["search"] = ProviderUnavailable("backend down")
    buggy.raises["search"] = ValueError("bug")
    results = await asyncio.gather(
        *(
            reg.search(pid, query(f"q{n % 7}"), budget_s=2)
            for n in range(60)
            for pid in ("good", "down", "buggy")
        )
    )
    by_provider: dict[str, Counter[str]] = {}
    for result in results:
        by_provider.setdefault(result.provider, Counter())[result.state] += 1
    assert set(by_provider["good"]) <= {"fetched", "fresh"}
    assert set(by_provider["down"]) <= {"error", "skipped"}
    assert set(by_provider["buggy"]) <= {"error", "skipped"}
    assert good.calls["search"] == 7  # one call per distinct query (single flight)
    assert down.calls["search"] <= 7 and buggy.calls["search"] <= 7
    assert reg.health("good").status == OK
    assert reg.health("down").status == DOWN and reg.health("buggy").status == DOWN
    assert reg.with_capability(Capability.SEARCH) == ["buggy", "down", "good"]


async def test_a_provider_returning_garbage_fails_its_call(env: Env) -> None:
    reg = await env.started({"fake": FakeProvider})
    provider = running(reg, "fake")

    async def garbage(q: SearchQuery) -> Any:
        return {"tracks": "not a list"}

    provider.search = garbage  # type: ignore[method-assign]
    result = await reg.search("fake", query("x"), budget_s=1)
    assert result == CallResult("fake", None, "error", "unavailable: ValidationError")
    assert await env.cache.keys("call:fake:search") == []


# --------------------------------------------------------------------------------------
# Health
# --------------------------------------------------------------------------------------


async def test_refresh_health_merges_reported_and_observed_health(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ProviderRegistry, "health_timeout_s", 0.1)
    reg = await env.started(
        {pid: provider_class(pid) for pid in ("a", "b", "c", "d")}, failure_threshold=1
    )
    a, b, c, d = (running(reg, pid) for pid in "abcd")
    a.reported = ProviderHealth(status=DEGRADED, reason="not logged in")
    b.reported = RuntimeError("health bug")
    c.health_delay = 5.0
    d.reported = ProviderHealth(status=DEGRADED, reason="slow backend")
    d.raises["search"] = ProviderUnavailable("down")
    await reg.search("d", query("x"), budget_s=1)  # trips d's circuit

    t0 = time.perf_counter()
    await reg.refresh_health()
    assert time.perf_counter() - t0 < 1.0  # a hanging health() costs its timeout only

    assert reg.health("a") == ProviderHealth(
        status=DEGRADED, reason="not logged in", checked_at=env.clock.now()
    )
    assert (reg.health("b").status, reg.health("b").reason) == (
        DEGRADED,
        "health check failed (RuntimeError)",
    )
    assert (reg.health("c").status, reg.health("c").reason) == (
        DEGRADED,
        "health check timed out after 0.1 s",
    )
    health_d = reg.health("d")
    assert health_d.status == DOWN  # observed down beats reported degraded
    assert health_d.reason is not None and health_d.reason.startswith("circuit open")
    assert list(reg.all_health()) == reg.ids()

    # Observed degraded beats reported ok; equally bad ones keep both reasons.
    a.raises["search"] = AuthExpired("token expired")
    await reg.search("a", query("y"), budget_s=1)
    a.reported = ProviderHealth(status=OK, reason="1234 tracks")
    await reg.refresh_health()
    assert (reg.health("a").status, reg.health("a").reason) == (
        DEGRADED,
        "auth expired: token expired",
    )
    a.reported = ProviderHealth(status=DEGRADED, reason="not logged in")
    await reg.refresh_health()
    assert reg.health("a").reason == "auth expired: token expired; not logged in"
    # Both ok: the provider's own reason is kept.
    del a.raises["search"]
    await reg.search("a", query("z"), budget_s=1)
    a.reported = ProviderHealth(status=OK, reason="1234 tracks")
    await reg.refresh_health()
    assert (reg.health("a").status, reg.health("a").reason) == (OK, "1234 tracks")


# --------------------------------------------------------------------------------------
# Artwork
# --------------------------------------------------------------------------------------


async def test_artwork(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    reg = await env.started({"fake": FakeProvider}, failure_threshold=1)
    provider = running(reg, "fake")
    ref = ArtworkRef(provider="fake", key="k1", url="https://img.test/k1.jpg")
    assert await reg.artwork("fake", ref, timeout_s=1) == b"img:k1"
    provider.artwork_data = bytearray(b"raw")
    assert await reg.artwork("fake", ref, timeout_s=1) == b"raw"
    for nothing in (b"", "not bytes", 42):
        provider.artwork_data = nothing
        assert await reg.artwork("fake", ref, timeout_s=1) is None
    provider.artwork_data = None

    # Failures and timeouts give None and never touch the provider's health.
    caplog.set_level(logging.ERROR, logger=LOG.name)
    for error in (ProviderUnavailable("cdn down"), NotFound("gone"), ValueError("bug")):
        provider.raises["artwork"] = error
        assert await reg.artwork("fake", ref, timeout_s=1) is None
    del provider.raises["artwork"]
    provider.delays["artwork"] = 1.0
    assert await reg.artwork("fake", ref, timeout_s=0.05) is None
    del provider.delays["artwork"]
    assert reg.available("fake") and reg.health("fake").status == OK
    assert any(r.exc_info and r.exc_info[0] is ValueError for r in caplog.records)

    calls = provider.calls["artwork"]
    assert await reg.artwork("fake", ref, timeout_s=0) is None  # no time left: not called
    assert await reg.artwork("nope", ref, timeout_s=1) is None
    provider.raises["search"] = ProviderUnavailable("down")
    await reg.search("fake", query("x"), budget_s=1)  # opens the circuit (threshold 1)
    assert await reg.artwork("fake", ref, timeout_s=1) is None  # skipped while down
    env.clock.advance(31)  # half-open: artwork never takes the trial slot
    assert await reg.artwork("fake", ref, timeout_s=1) is None
    assert provider.calls["artwork"] == calls


# --------------------------------------------------------------------------------------
# Change notifications
# --------------------------------------------------------------------------------------


async def test_notify_changed_invalidates_then_calls_listeners_once_per_burst(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.ERROR, logger=LOG.name)
    monkeypatch.setattr(ProviderRegistry, "notify_coalesce_s", 0.05)
    reg = await env.started({"fake": FakeProvider})
    events: list[str] = []
    real_invalidate = reg.invalidate

    async def invalidate(provider_id: str) -> None:
        events.append(f"invalidate {provider_id}")
        await real_invalidate(provider_id)

    monkeypatch.setattr(reg, "invalidate", invalidate)

    def broken(provider_id: str) -> None:
        raise RuntimeError("listener bug")

    reg.add_change_listener(broken)
    reg.add_change_listener(lambda pid: events.append(f"listener {pid}"))
    await reg.browse_roots("fake", budget_s=1)
    ctx = context(reg, "fake")
    assert ctx.notify_changed is not None

    for _ in range(5):
        ctx.notify_changed()
    await eventually(lambda: "listener fake" in events)
    await env.bg.wait_idle(timeout=5)
    assert events == ["invalidate fake", "listener fake"]  # one delivery for the burst
    assert await env.cache.keys("call:fake:browse_roots") == []
    assert "listener bug" in caplog.text  # logged, never raised

    # From a worker thread (e.g. inside run_sync) too.
    await ctx.run_sync(ctx.notify_changed, timeout=5)
    await eventually(lambda: events.count("listener fake") == 2)
    await env.bg.wait_idle(timeout=5)
    assert events.count("invalidate fake") == 2

    # A notification during a delivery is delivered again afterwards.
    reg.add_change_listener(lambda pid: ctx.notify_changed() if len(events) < 8 else None)
    ctx.notify_changed()
    await eventually(lambda: events.count("listener fake") >= 4)
    await env.bg.wait_idle(timeout=5)

    await reg.stop()
    ctx.notify_changed()  # ignored after stop
    await asyncio.sleep(0.1)
    assert events.count("listener fake") == 4


# --------------------------------------------------------------------------------------
# Stop
# --------------------------------------------------------------------------------------


async def test_stop_stops_providers_closes_clients_and_refuses_calls(env: Env) -> None:
    reg = await env.started({"a": provider_class("a"), "b": provider_class("b")})
    providers = [running(reg, "a"), running(reg, "b")]
    await reg.search("a", query("q"), budget_s=1)
    await reg.stop()
    assert all(p.stopped for p in providers)
    assert len(env.clients) == 2 and all(client.is_closed for client in env.clients)
    assert reg.ids() == [] and reg.get("a") is None and reg.all_health() == {}
    assert not reg.available("a")
    assert reg.index_view("a") is None
    assert reg.diagnostics("a") is None
    with pytest.raises(NotRunning):
        await reg.call("a", "search", search_fn("q"))
    assert (await reg.search("a", query("q"), budget_s=1)).state == "fresh"  # from cache
    nothing = await reg.search("a", query("other"), budget_s=1)
    assert nothing == CallResult("a", None, "skipped", "not running")
