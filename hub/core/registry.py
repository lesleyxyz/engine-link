"""Provider registry: loads plugins, owns their contexts and health, and is the only way the
core calls a provider.

Loading: entry points in the ``hub.providers`` group (or injected ``factories`` in tests).
For each, the ``[providers.<id>]`` section is validated against the class's
``config_model``; disabled, misconfigured, failing-to-import or failing-to-start providers
are skipped and logged, never fatal. ``start(ctx)`` runs under a timeout.

Every call goes through ``call()``:

- capability check (a provider is only called for what it declares);
- per-provider timeout (``timeout_s`` config, else the class default), inside the caller's
  budget;
- typed errors update health: ``AuthExpired`` -> degraded; ``RateLimited`` -> degraded and
  calls are skipped until ``retry_after``; ``ProviderUnavailable``, timeouts and unexpected
  exceptions count as failures (unexpected ones are logged with a traceback and re-raised
  as ``ProviderUnavailable``); ``NotFound`` does not affect health;
- a circuit breaker: after ``failure_threshold`` consecutive failures the provider is
  *down* and skipped for a cooldown that doubles on each re-open (capped), then one trial
  call is let through (half-open); a success closes the circuit.

The typed helpers (``search``, ``browse_roots``, ``browse``, ``lookup``) add caching through
``Cache.get_or_fetch`` under namespace ``"call:<provider>:<op>"`` with stale-while-revalidate
and return a ``CallResult`` instead of raising. When a provider is skipped (down, rate
limited, not capable) they still serve any usable cached value.

Details:

- Providers load and start concurrently. Imports run in a thread; each ``start()`` runs in
  its own task for at most ``start_timeout_s``, so one that hangs (even one that ignores
  cancellation) never holds the others up. A provider whose start fails is stopped again,
  best effort, and its HTTP client closed.
- Each provider gets its own ``httpx.AsyncClient`` from ``http_factory`` (cookie jars are
  never shared) inside a ``ProviderHttpClient`` that keeps one token bucket per host at
  ``rate_limit_per_s`` (config, else the class's ``default_rate_limit_per_s``), with the
  class's ``host_rate_limits`` overriding single hosts.
- Call timeouts: ``call(timeout_s=...)`` when given; else the class's
  ``op_timeouts_s[op]``; else the config's ``timeout_s``; else ``default_timeout_s``.
- ``ctx.spawn(coro, name=...)`` runs ``coro`` through ``BackgroundTasks.spawn`` as
  ``"<id>: <name>"``; whatever still runs when the provider stops is cancelled. It is meant
  for bounded work: a spawned task holds one of the hub's background slots while it runs,
  so long-lived loops stay the provider's own tasks.
- ``ctx.notify_changed()`` (cheap, callable from any thread) drops the provider's cached
  browse results, then calls every change listener with the provider id. Notifications
  within ``notify_coalesce_s`` (about 1 s) of each other are delivered once.
- Artwork goes through ``call()``'s skip rules but never feeds the circuit breaker or the
  health state: a slow image CDN must not take a provider's search and browse down.
- A skipped provider's typed helpers serve the cache (stale too, without a refresh) or join
  a fetch for the same key that is already in flight (late search results are collected
  that way), but never start a call. Providers that are not running (skipped at startup,
  or after ``stop()``) are served the same way, so a playlist opened before a restart keeps
  opening while its provider is broken. An operation the provider does not declare is
  skipped without looking at the cache.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path
from typing import Any, ClassVar, Generic, Literal, TypeVar

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache, CacheResult, call_key
from hub.core.clock import Clock
from hub.core.index import TrackIndex
from hub.core.models import (
    HUB_PROVIDER,
    PROVIDER_ID_RE,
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
from hub.providers.base import (
    AuthExpired,
    NotFound,
    Provider,
    ProviderConfig,
    ProviderContext,
    ProviderError,
    ProviderUnavailable,
    RateLimited,
    SyncRunner,
    TrackIndexView,
)
from hub.providers.http import MAX_RETRY_AFTER_S, ProviderHttpClient, normalize_host_rate_limits
from hub.storage.secrets import SecretsStore

T = TypeVar("T")

ENTRY_POINT_GROUP = "hub.providers"

CallState = Literal["fresh", "stale", "fetched", "pending", "error", "timeout", "skipped"]

# The capability an operation needs. call() refuses an operation the provider does not
# declare; operation names not listed here are not gated.
OP_CAPABILITIES: Mapping[str, Capability] = {
    "search": Capability.SEARCH,
    "browse_roots": Capability.BROWSE,
    "browse": Capability.BROWSE,
    "lookup": Capability.LOOKUP,
    "artwork": Capability.ARTWORK,
    "resolve": Capability.RESOLVE,
    "mirror": Capability.MIRROR,
}

DEFAULT_RETRY_AFTER_S = 30.0  # backoff for a RateLimited without retry_after
_MAX_REASON_CHARS = 200
_SEVERITY = {HealthStatus.OK: 0, HealthStatus.DEGRADED: 1, HealthStatus.DOWN: 2}

_NODES: TypeAdapter[list[Node]] = TypeAdapter(list[Node])
_OPTIONAL_TRACK: TypeAdapter[Track | None] = TypeAdapter(Track | None)


@dataclass(frozen=True)
class CallResult(Generic[T]):
    """Outcome of a cached provider call. ``value`` is set for fresh/stale/fetched.

    ``pending``: the budget ran out and the call continues in the background. ``timeout``:
    the provider's own timeout fired. ``skipped``: not called (down, rate limited, not
    capable) and nothing cached. ``error`` holds a short reason, never a traceback.
    """

    provider: str
    value: T | None
    state: CallState
    error: str | None = None

    @property
    def has_value(self) -> bool:
        return self.state in ("fresh", "stale", "fetched")


class ProviderSkipped(ProviderUnavailable):
    """``call()`` did not call the provider at all; see the subclasses."""


class NotRunning(ProviderSkipped):
    """The provider is unknown, was skipped at startup, or the registry has stopped."""


class NotCapable(ProviderSkipped):
    """The provider does not declare the capability the operation needs."""


class CircuitOpen(ProviderSkipped):
    """The provider's circuit is open, or its half-open trial call is in flight."""


class _Expired(TimeoutError):
    """A registry-imposed time limit (start, stop, health) passed."""


@dataclass
class _Observed:
    """What calls have shown about one provider: the circuit breaker and health state."""

    failures: int = 0  # consecutive
    tripped: bool = False  # circuit open or half-open; only a success closes it
    open_until: float = 0.0  # clock.monotonic(); calls are skipped before this
    cooldown_s: float = 0.0  # length of the current open period (doubles on a re-open)
    trial: bool = False  # the half-open trial call is in flight
    limited_until: float = 0.0  # clock.monotonic(); rate-limit backoff
    auth_problem: str | None = None  # the last AuthExpired, until a call succeeds
    last_ok: float | None = None  # clock.time() of the last success
    last_error: str | None = None
    last_error_at: float | None = None
    observed_at: float | None = None  # clock.time() of the last recorded outcome


@dataclass(eq=False)
class _Slot:
    """One provider that is starting or running, with everything the registry keeps."""

    pid: str
    name: str  # the entry point name or factory key it came from
    provider: Provider
    config: Any
    timeout_s: float
    op_timeouts: dict[str, float]
    client: httpx.AsyncClient | None = None
    ctx: ProviderContext | None = None
    title: str = ""
    tag: str | None = None
    capabilities: frozenset[Capability] = frozenset()
    observed: _Observed = field(default_factory=_Observed)
    reported: ProviderHealth | None = None  # the provider's own last health()
    tasks: set[asyncio.Task[Any]] = field(default_factory=set)  # spawned via ctx.spawn


@dataclass(eq=False)
class _Plan:
    name: str
    pid: str
    target: Any  # a provider class, or a factory that returns an instance
    source: Any  # where class-level settings are read: the class, or the instance
    instance: Provider | None


@dataclass(frozen=True)
class _Settings:
    rate_limit_per_s: float | None
    timeout_s: float
    op_timeouts: dict[str, float]
    host_rate_limits: dict[str, float]


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------


def _short(text: str) -> str:
    line = " ".join(text.split())
    return line if len(line) <= _MAX_REASON_CHARS else line[: _MAX_REASON_CHARS - 3] + "..."


def _reason(exc: BaseException) -> str:
    """A short single-line reason for a ``CallResult`` or a health line; no traceback."""
    if isinstance(exc, ProviderSkipped):
        return _short(str(exc)) or "skipped"
    if isinstance(exc, RateLimited):
        return "rate limited"
    if isinstance(exc, TimeoutError):
        return "timed out"
    if isinstance(exc, asyncio.CancelledError):
        return "cancelled"
    if isinstance(exc, AuthExpired):
        label = "auth expired"
    elif isinstance(exc, NotFound):
        label = "not found"
    elif isinstance(exc, ProviderUnavailable):
        label = "unavailable"
    else:
        label = type(exc).__name__
    text = _short(str(exc))
    return f"{label}: {text}" if text and text != label else label


def _valid_pid(value: object) -> bool:
    return isinstance(value, str) and bool(PROVIDER_ID_RE.fullmatch(value))


def _positive_seconds(value: object) -> bool:
    return (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


def _settings(source: Any, cfg: Any) -> _Settings:
    """Rate, timeouts and per-host limits from the config and the class. ``ValueError``."""
    rate = getattr(cfg, "rate_limit_per_s", None)
    if rate is None:
        rate = getattr(source, "default_rate_limit_per_s", None)
    if rate is not None and (
        isinstance(rate, bool) or not isinstance(rate, int | float) or not rate > 0
    ):
        raise ValueError(f"rate_limit_per_s must be positive, not {rate!r}")
    timeout: Any = getattr(cfg, "timeout_s", None)
    if timeout is None:
        timeout = getattr(source, "default_timeout_s", 10.0)
    if not _positive_seconds(timeout):
        raise ValueError(f"timeout_s must be a positive number of seconds, not {timeout!r}")
    op_timeouts: dict[str, float] = {}
    for op, value in dict(getattr(source, "op_timeouts_s", None) or {}).items():
        if not _positive_seconds(value):
            raise ValueError(f"op_timeouts_s[{op!r}] must be positive seconds, not {value!r}")
        op_timeouts[str(op)] = float(value)
    host_limits = normalize_host_rate_limits(getattr(source, "host_rate_limits", None) or {})
    return _Settings(
        rate_limit_per_s=None if rate is None else float(rate),
        timeout_s=float(timeout),
        op_timeouts=op_timeouts,
        host_rate_limits=host_limits,
    )


def _config_errors(exc: ValidationError) -> str:
    # Locations and messages only: the offending input values are not repeated.
    parts = [
        f"{'.'.join(str(p) for p in err.get('loc', ())) or 'section'}: {err.get('msg', '')}"
        for err in exc.errors(include_url=False, include_input=False)
    ]
    return _short("; ".join(parts)) or "invalid"


def _aware(when: datetime | None) -> datetime | None:
    if when is not None and when.tzinfo is None:
        return when.replace(tzinfo=UTC)
    return when


def _merge(observed: ProviderHealth, reported: ProviderHealth | None) -> ProviderHealth:
    """The worse of the two wins (down > degraded > ok); equal ones keep both reasons."""
    if reported is None:
        return observed
    mine, theirs = _SEVERITY[observed.status], _SEVERITY[reported.status]
    if mine > theirs:
        status, reason = observed.status, observed.reason
    elif theirs > mine:
        status, reason = reported.status, reported.reason
    else:
        reasons = [r for r in (observed.reason, reported.reason) if r]
        status, reason = observed.status, "; ".join(dict.fromkeys(reasons)) or None
    times = [t for t in (_aware(observed.checked_at), _aware(reported.checked_at)) if t]
    return ProviderHealth(status=status, reason=reason, checked_at=max(times) if times else None)


def _filters_arg(filters: Sequence[TrackFilter]) -> list[list[Any]]:
    """Filters in a canonical order: AND across filters and OR within one are both
    order-free, so equivalent filter lists share a cache entry."""
    canon = {(f.field, tuple(sorted(set(f.values)))) for f in filters}
    return [[name, list(values)] for name, values in sorted(canon)]


def _page_ttl(default_s: float) -> Callable[[Any], float]:
    def ttl(page: Any) -> float:
        wanted = getattr(page, "cache_ttl_s", None)
        if wanted is None or not math.isfinite(wanted):
            return default_s
        return max(0.0, float(wanted))

    return ttl


def _dump_model(value: BaseModel) -> Any:
    return value.model_dump(mode="json")


def _dump_nodes(nodes: list[Node]) -> Any:
    return _NODES.dump_python(nodes, mode="json")


def _dump_track(track: Track | None) -> Any:
    return None if track is None else track.model_dump(mode="json")


# Fetchers: call the provider and check the result's type, so a provider returning garbage
# fails its own call (a counted failure) instead of breaking a caller later.


async def _fetch_search(q: SearchQuery, provider: Provider) -> SearchPage:
    page = await provider.search(q)
    return page if isinstance(page, SearchPage) else SearchPage.model_validate(page)


async def _fetch_roots(provider: Provider) -> list[Node]:
    return _NODES.validate_python(await provider.browse_roots())


async def _fetch_browse(node_key: str, page: PageRequest, provider: Provider) -> NodePage:
    result = await provider.browse(node_key, page)
    return result if isinstance(result, NodePage) else NodePage.model_validate(result)


async def _fetch_lookup(track_key: str, provider: Provider) -> Track | None:
    try:
        track = await provider.lookup(track_key)
    except NotFound:
        return None  # the same answer as None: the provider has no such track
    return _OPTIONAL_TRACK.validate_python(track)


async def _fetch_artwork(ref: ArtworkRef, provider: Provider) -> bytes | None:
    return await provider.artwork(ref)


async def _refuse(error: ProviderError) -> Any:
    raise error


def _entry_points() -> list[EntryPoint]:
    # Looked up at call time, so tests can patch this module's ``entry_points``.
    return list(entry_points(group=ENTRY_POINT_GROUP))


# --------------------------------------------------------------------------------------
# The registry
# --------------------------------------------------------------------------------------


class ProviderRegistry:
    # Tunables; class attributes so the constructor keeps its documented signature.
    stop_timeout_s: ClassVar[float] = 10.0  # per provider: stop(), then its spawned tasks
    health_timeout_s: ClassVar[float] = 2.0  # per provider health() in refresh_health()
    notify_coalesce_s: ClassVar[float] = 1.0  # change notifications closer than this merge
    close_timeout_s: ClassVar[float] = 5.0  # per HTTP client aclose()

    def __init__(
        self,
        *,
        config: HubConfig,
        cache: Cache,
        index: TrackIndex,
        secrets: SecretsStore,
        http_factory: Callable[[], httpx.AsyncClient],
        runner: SyncRunner,
        clock: Clock,
        background: BackgroundTasks,
        log: logging.Logger,
        data_dir: Path,
        factories: Mapping[str, Callable[[], Provider]] | None = None,
        start_timeout_s: float = 20.0,
        failure_threshold: int = 3,
        cooldown_s: float = 30.0,
        max_cooldown_s: float = 600.0,
    ) -> None:
        """``factories`` replaces entry-point discovery (tests); keys are provider ids.

        ``http_factory`` makes one ``httpx.AsyncClient`` per provider (normally
        ``hub.providers.http.make_shared_client``), so providers never share a cookie jar;
        the registry closes them in ``stop()``.
        """
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be at least 1")
        if not start_timeout_s > 0:
            raise ValueError("start_timeout_s must be positive")
        if not cooldown_s > 0 or not max_cooldown_s >= cooldown_s:
            raise ValueError("need 0 < cooldown_s <= max_cooldown_s")
        self._config = config
        self._cache = cache
        self._index = index
        self._secrets = secrets
        self._http_factory = http_factory
        self._runner = runner
        self._clock = clock
        self._background = background
        self._log = log
        self._data_dir = data_dir
        self._factories = dict(factories) if factories is not None else None
        self._start_timeout_s = start_timeout_s
        self._failure_threshold = failure_threshold
        self._cooldown_s = cooldown_s
        self._max_cooldown_s = max_cooldown_s
        self._state: Literal["new", "starting", "running", "stopping", "stopped"] = "new"
        self._lifecycle = asyncio.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._slots: dict[str, _Slot] = {}  # running providers
        self._order: list[str] = []
        self._rank: dict[str, int] = {}
        self._skipped: dict[str, str] = {}  # provider id -> why it is not running
        self._skip_log: list[tuple[str, str]] = []  # (label, reason) for the summary line
        self._listeners: list[Callable[[str], None]] = []
        self._dirty: set[str] = set()  # providers with an undelivered change notification
        self._notifiers: dict[str, asyncio.Task[Any]] = {}
        self._abandoned: set[asyncio.Future[Any]] = set()

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        """Load, validate and start every provider. Never raises for a provider's sake;
        each one that cannot run is logged and skipped. Runs once."""
        async with self._lifecycle:
            if self._state != "new":
                return
            self._state = "starting"
            self._loop = asyncio.get_running_loop()
            candidates = await self._candidates()
            planned = await asyncio.gather(
                *(self._plan(name, loader, is_ep) for name, loader, is_ep in candidates)
            )
            plans: list[_Plan] = []
            claimed: dict[str, str] = {}
            for plan in planned:
                if plan is None:
                    continue
                if plan.pid in claimed:
                    self._log.error(
                        "providers %r and %r both declare the id %r; keeping %r",
                        claimed[plan.pid],
                        plan.name,
                        plan.pid,
                        claimed[plan.pid],
                    )
                    self._skip(plan.name, None, f"duplicate provider id {plan.pid!r}")
                    continue
                claimed[plan.pid] = plan.name
                plans.append(plan)
            known = set(claimed) | {name for name, _loader, _is_ep in candidates}
            for section in sorted(set(self._config.providers) - known):
                self._log.warning(
                    "[providers.%s] in the config matches no installed provider; ignored (typo?)",
                    section,
                )
            await asyncio.gather(*(self._start_one(plan) for plan in plans))
            self._state = "running"
            self._reorder()
            self._log.info(
                "providers started: %s; skipped: %s",
                ", ".join(self._order) or "none",
                "; ".join(f"{label} ({reason})" for label, reason in self._skip_log) or "none",
            )

    async def stop(self) -> None:
        """Stop every provider (concurrently, each under ``stop_timeout_s``), cancel the
        tasks they spawned and close their HTTP clients. Runs once."""
        async with self._lifecycle:
            if self._state == "stopped":
                return
            self._state = "stopping"
            notifiers = [t for t in self._notifiers.values() if not t.done()]
            for task in notifiers:
                task.cancel()
            self._dirty.clear()
            slots = list(self._slots.values())
            self._slots.clear()
            self._reorder()
            if notifiers:
                await asyncio.wait(notifiers, timeout=self.stop_timeout_s)
            if slots:
                await asyncio.gather(*(self._teardown(slot, stop=True) for slot in slots))
            self._state = "stopped"
            if slots:
                self._log.info("providers stopped: %s", ", ".join(s.pid for s in slots))

    def add_change_listener(self, callback: Callable[[str], None]) -> None:
        """``callback(provider_id)`` runs (synchronously; must not block) after a provider
        calls ``ctx.notify_changed()`` and the registry has dropped its cached browse
        results. The core uses it to rebuild that provider's tree and announce changes."""
        self._listeners.append(callback)

    # -- introspection -------------------------------------------------------------------

    def ids(self) -> list[str]:
        """Running providers in priority order: ``search.provider_priority`` first, then the
        rest alphabetically. This is also the order of provider folders in the tree."""
        return list(self._order)

    def get(self, provider_id: str) -> Provider | None:
        slot = self._slots.get(provider_id)
        return None if slot is None else slot.provider

    def title(self, provider_id: str) -> str:
        """The provider's folder title; the id itself for a provider that is not running."""
        slot = self._slots.get(provider_id)
        return provider_id if slot is None else slot.title

    def tag(self, provider_id: str) -> str | None:
        slot = self._slots.get(provider_id)
        return None if slot is None else slot.tag

    def has(self, provider_id: str, capability: Capability) -> bool:
        slot = self._slots.get(provider_id)
        return slot is not None and capability in slot.capabilities

    def with_capability(self, capability: Capability) -> list[str]:
        """Running providers declaring ``capability``, in priority order."""
        return [pid for pid in self._order if self.has(pid, capability)]

    def priority(self, provider_id: str) -> int:
        """Rank in ``ids()`` order (0 = highest); unknown providers rank last."""
        return self._rank.get(provider_id, len(self._order))

    def health(self, provider_id: str) -> ProviderHealth:
        """Observed call health merged with the provider's own last ``health()`` report
        (the worse wins). A provider that is not running is *down*, with the reason it was
        skipped ("disabled", "start timed out after 20 s", ...)."""
        slot = self._slots.get(provider_id)
        if slot is None:
            why = self._skipped.get(provider_id, "not running")
            return ProviderHealth(status=HealthStatus.DOWN, reason=why)
        status, reason = self._observed_status(slot)
        at = slot.observed.observed_at
        observed = ProviderHealth(
            status=status,
            reason=reason,
            checked_at=None if at is None else datetime.fromtimestamp(at, UTC),
        )
        return _merge(observed, slot.reported)

    def all_health(self) -> dict[str, ProviderHealth]:
        """``health()`` of every running provider, in ``ids()`` order (``skipped()`` lists
        the others)."""
        return {pid: self.health(pid) for pid in self._order}

    def skipped(self) -> dict[str, str]:
        """Providers found but not running, mapped to the reason (for ``/health``)."""
        return dict(self._skipped)

    def diagnostics(self, provider_id: str) -> dict[str, Any] | None:
        """JSON-able call bookkeeping of a running provider: circuit state, consecutive
        failures, last success and last error (times in epoch seconds)."""
        slot = self._slots.get(provider_id)
        if slot is None:
            return None
        obs = slot.observed
        now = self._clock.monotonic()
        epoch = self._clock.time()
        if not obs.tripped:
            circuit = "closed"
        elif obs.trial or now >= obs.open_until:
            circuit = "half-open"
        else:
            circuit = "open"
        return {
            "circuit": circuit,
            "consecutive_failures": obs.failures,
            "open_until": epoch + obs.open_until - now if circuit == "open" else None,
            "rate_limited_until": (
                epoch + obs.limited_until - now if obs.limited_until > now else None
            ),
            "last_ok": obs.last_ok,
            "last_error": obs.last_error,
            "last_error_at": obs.last_error_at,
            "auth_problem": obs.auth_problem,
        }

    def available(self, provider_id: str) -> bool:
        """Running, circuit not open, and not inside a rate-limit backoff."""
        return self._skip_error(self._slots.get(provider_id)) is None

    def index_view(self, provider_id: str) -> TrackIndexView | None:
        """Read access to a running provider's track index (for resolvers)."""
        return self._index.view(provider_id) if provider_id in self._slots else None

    async def refresh_health(self) -> None:
        """Ask every provider for ``health()`` (with a short timeout) and merge it with the
        observed call health. Run periodically."""
        slots = list(self._slots.values())
        if slots:
            await asyncio.gather(*(self._refresh_one(slot) for slot in slots))

    # -- calls ---------------------------------------------------------------------------

    async def call(
        self,
        provider_id: str,
        op: str,
        fn: Callable[[Provider], Awaitable[T]],
        *,
        timeout_s: float | None = None,
    ) -> T:
        """Run ``fn(provider)`` with circuit breaker, timeout and health bookkeeping.

        Raises ``ProviderError`` subclasses or ``TimeoutError``; never anything else.
        ``timeout_s=None`` uses the provider's own timeout.

        While a provider is skipped this raises at once without calling it:
        ``CircuitOpen("circuit open")`` or ``RateLimited(remaining)``; also ``NotRunning``
        and ``NotCapable`` (all ``ProviderSkipped``, a ``ProviderUnavailable``). A
        ``timeout_s`` of 0 or less raises ``TimeoutError`` without calling or counting.
        """
        return await self._invoke(provider_id, op, fn, timeout_s=timeout_s, observe=True)

    async def search(
        self,
        provider_id: str,
        q: SearchQuery,
        *,
        budget_s: float | None,
        prefer_fresh: bool = False,
    ) -> CallResult[SearchPage]:
        """Cached by ``(q.normalized, q.limit, q.filters)``; TTL ``ttl_search_s`` unless the
        page sets ``cache_ttl_s``. ``prefer_fresh``: a stale page is refetched within
        ``budget_s`` and served only when that fails (``Cache.get_or_fetch``)."""
        return await self._cached(
            provider_id,
            "search",
            {"q": q.normalized, "limit": q.limit, "filters": _filters_arg(q.filters)},
            functools.partial(_fetch_search, q),
            ttl_s=_page_ttl(float(self._config.cache.ttl_search_s)),
            encode=_dump_model,
            decode=SearchPage.model_validate,
            budget_s=budget_s,
            prefer_fresh=prefer_fresh,
        )

    async def browse_roots(
        self, provider_id: str, *, budget_s: float | None
    ) -> CallResult[list[Node]]:
        """TTL ``ttl_library_s``."""
        return await self._cached(
            provider_id,
            "browse_roots",
            {},
            _fetch_roots,
            ttl_s=float(self._config.cache.ttl_library_s),
            encode=_dump_nodes,
            decode=_NODES.validate_python,
            budget_s=budget_s,
        )

    async def browse(
        self, provider_id: str, node_key: str, page: PageRequest, *, budget_s: float | None
    ) -> CallResult[NodePage]:
        """Cached by ``(node_key, page)``; TTL ``ttl_library_s`` unless the page sets
        ``cache_ttl_s`` (Beatport charts ask for ``ttl_charts_s``)."""
        return await self._cached(
            provider_id,
            "browse",
            {"node": node_key, "offset": page.offset, "limit": page.limit},
            functools.partial(_fetch_browse, node_key, page),
            ttl_s=_page_ttl(float(self._config.cache.ttl_library_s)),
            encode=_dump_model,
            decode=NodePage.model_validate,
            budget_s=budget_s,
        )

    async def lookup(
        self, provider_id: str, track_key: str, *, budget_s: float | None
    ) -> CallResult[Track | None]:
        """TTL ``ttl_lookup_s``. "No such track" (None, or ``NotFound`` from the provider)
        is a value too, cached for at most ``ttl_library_s``."""
        found_ttl = float(self._config.cache.ttl_lookup_s)
        missing_ttl = min(found_ttl, float(self._config.cache.ttl_library_s))
        return await self._cached(
            provider_id,
            "lookup",
            {"key": track_key},
            functools.partial(_fetch_lookup, track_key),
            ttl_s=lambda track: found_ttl if track is not None else missing_ttl,
            encode=_dump_track,
            decode=_OPTIONAL_TRACK.validate_python,
            budget_s=budget_s,
        )

    async def artwork(self, provider_id: str, ref: ArtworkRef, *, timeout_s: float) -> bytes | None:
        """Raw image bytes or None (not capable, skipped, failed, not found). Not cached
        here: the artwork service caches the resized thumbnail."""
        if not self.has(provider_id, Capability.ARTWORK):
            return None
        try:
            data = await self._invoke(
                provider_id,
                "artwork",
                functools.partial(_fetch_artwork, ref),
                timeout_s=timeout_s,
                observe=False,
            )
        except (ProviderError, TimeoutError) as exc:
            self._log.debug(
                "provider %r: no artwork for %r (%s)", provider_id, ref.key, _reason(exc)
            )
            return None
        if isinstance(data, bytes | bytearray | memoryview) and len(data) > 0:
            return bytes(data)
        return None

    async def invalidate(self, provider_id: str) -> None:
        """Drop this provider's cached browse results (e.g. after a Local rescan)."""
        for op in ("browse_roots", "browse"):
            namespace = f"call:{provider_id}:{op}"
            for key in await self._cache.keys(namespace):
                await self._cache.delete(namespace, key)

    # -- call internals ------------------------------------------------------------------

    async def _invoke(
        self,
        provider_id: str,
        op: str,
        fn: Callable[[Provider], Awaitable[T]],
        *,
        timeout_s: float | None,
        observe: bool,
    ) -> T:
        slot = self._slots.get(provider_id)
        if slot is None:
            raise NotRunning("not running")
        capability = OP_CAPABILITIES.get(op)
        if capability is not None and capability not in slot.capabilities:
            raise NotCapable("not capable")
        if timeout_s is not None and not timeout_s > 0:
            raise TimeoutError("no time left for the call")
        timeout = float(timeout_s) if timeout_s is not None else self._timeout_for(slot, op)
        limit = asyncio.timeout(timeout)
        trial = self._admit(slot, observe=observe)
        try:
            async with limit:
                result = await fn(slot.provider)
        except TimeoutError:
            if observe:
                # The provider's own TimeoutError (e.g. from run_sync) counts the same.
                why = f"timed out after {timeout:g} s" if limit.expired() else "timed out"
                self._failed(slot, op, why, trial=trial)
            raise
        except NotFound:
            raise
        except AuthExpired as exc:
            if observe:
                self._auth_expired(slot, exc)
            raise
        except RateLimited as exc:
            if observe:
                self._rate_limited(slot, exc)
            raise
        except ProviderError as exc:
            if observe:
                self._failed(slot, op, _reason(exc), trial=trial)
            raise
        except Exception as exc:
            self._log.error(
                "provider %r: %s raised %s", provider_id, op, type(exc).__name__, exc_info=exc
            )
            if observe:
                self._failed(slot, op, f"unexpected {type(exc).__name__}", trial=trial)
            raise ProviderUnavailable(type(exc).__name__) from exc
        finally:
            if trial:
                slot.observed.trial = False
        if observe:
            self._succeeded(slot)
        return result

    def _timeout_for(self, slot: _Slot, op: str) -> float:
        return slot.op_timeouts.get(op, slot.timeout_s)

    def _skip_error(self, slot: _Slot | None) -> ProviderError | None:
        """Why a call to this provider would be skipped right now, or None."""
        if slot is None:
            return NotRunning("not running")
        obs = slot.observed
        now = self._clock.monotonic()
        if obs.limited_until > now:
            return RateLimited(obs.limited_until - now)
        if obs.tripped and (now < obs.open_until or obs.trial):
            return CircuitOpen("circuit open")
        return None

    def _admit(self, slot: _Slot, *, observe: bool) -> bool:
        """Raise when calls to this provider are skipped right now; True when this call is
        the half-open circuit's one trial call."""
        obs = slot.observed
        now = self._clock.monotonic()
        if obs.limited_until > now:
            raise RateLimited(obs.limited_until - now)
        if not obs.tripped:
            return False
        # Only calls whose outcome feeds the breaker may be the trial.
        if now < obs.open_until or obs.trial or not observe:
            raise CircuitOpen("circuit open")
        obs.trial = True
        return True

    def _failed(self, slot: _Slot, op: str, reason: str, *, trial: bool) -> None:
        obs = slot.observed
        now = self._clock.monotonic()
        obs.failures += 1
        obs.last_error = f"{op}: {reason}"
        obs.last_error_at = obs.observed_at = self._clock.time()
        if trial:
            obs.cooldown_s = min(obs.cooldown_s * 2, self._max_cooldown_s)
            obs.open_until = now + obs.cooldown_s
            self._log.warning(
                "provider %r: trial call failed (%s); skipping it for %g s",
                slot.pid,
                obs.last_error,
                obs.cooldown_s,
            )
        elif not obs.tripped and obs.failures >= self._failure_threshold:
            obs.tripped = True
            obs.cooldown_s = self._cooldown_s
            obs.open_until = now + obs.cooldown_s
            self._log.warning(
                "provider %r is down after %d failed calls in a row (last: %s); skipping it "
                "for %g s",
                slot.pid,
                obs.failures,
                obs.last_error,
                obs.cooldown_s,
            )
        else:
            self._log.info("provider %r: %s", slot.pid, obs.last_error)

    def _succeeded(self, slot: _Slot) -> None:
        obs = slot.observed
        if obs.tripped:
            self._log.info("provider %r answers again; no longer skipped", slot.pid)
        obs.failures = 0
        obs.tripped = False
        obs.open_until = 0.0
        obs.cooldown_s = 0.0
        obs.auth_problem = None
        obs.last_ok = obs.observed_at = self._clock.time()

    def _auth_expired(self, slot: _Slot, exc: AuthExpired) -> None:
        obs = slot.observed
        reason = _reason(exc)
        if obs.auth_problem != reason:
            self._log.info("provider %r: %s", slot.pid, reason)
        obs.auth_problem = reason
        obs.observed_at = self._clock.time()

    def _rate_limited(self, slot: _Slot, exc: RateLimited) -> None:
        wait = exc.retry_after
        if not isinstance(wait, int | float) or isinstance(wait, bool) or not wait >= 0:
            wait = DEFAULT_RETRY_AFTER_S  # also None and NaN
        wait = min(float(wait), MAX_RETRY_AFTER_S)
        obs = slot.observed
        obs.limited_until = max(obs.limited_until, self._clock.monotonic() + wait)
        obs.observed_at = self._clock.time()
        if wait > 0:
            self._log.info("provider %r is rate limited; skipping it for %g s", slot.pid, wait)

    def _observed_status(self, slot: _Slot) -> tuple[HealthStatus, str | None]:
        obs = slot.observed
        now = self._clock.monotonic()
        if obs.tripped:
            if obs.trial:
                when = "trial call in progress"
            elif now < obs.open_until:
                when = f"next try in {math.ceil(obs.open_until - now)} s"
            else:
                when = "the next call is a trial"
            detail = f"{obs.failures} failed calls in a row, last: {obs.last_error}"
            return HealthStatus.DOWN, f"circuit open ({detail}); {when}"
        if obs.limited_until > now:
            return (
                HealthStatus.DEGRADED,
                f"rate limited; next try in {math.ceil(obs.limited_until - now)} s",
            )
        if obs.auth_problem:
            return HealthStatus.DEGRADED, obs.auth_problem
        if obs.failures:
            return HealthStatus.DEGRADED, f"last call failed ({obs.last_error})"
        return HealthStatus.OK, None

    async def _refresh_one(self, slot: _Slot) -> None:
        now = self._clock.now()
        try:
            reported = await self._bounded(slot.provider.health(), self.health_timeout_s)
            if not isinstance(reported, ProviderHealth):
                reported = ProviderHealth.model_validate(reported)
        except _Expired:
            reported = ProviderHealth(
                status=HealthStatus.DEGRADED,
                reason=f"health check timed out after {self.health_timeout_s:g} s",
                checked_at=now,
            )
        except Exception as exc:
            self._log.warning("provider %r: health() failed (%s)", slot.pid, type(exc).__name__)
            reported = ProviderHealth(
                status=HealthStatus.DEGRADED,
                reason=f"health check failed ({type(exc).__name__})",
                checked_at=now,
            )
        else:
            if reported.checked_at is None:
                reported = reported.model_copy(update={"checked_at": now})
        slot.reported = reported

    async def _cached(
        self,
        provider_id: str,
        op: str,
        args: dict[str, Any],
        fn: Callable[[Provider], Awaitable[Any]],
        *,
        ttl_s: float | Callable[[Any], float],
        encode: Callable[[Any], Any],
        decode: Callable[[Any], Any],
        budget_s: float | None,
        prefer_fresh: bool = False,
    ) -> CallResult[Any]:
        slot = self._slots.get(provider_id)
        if slot is not None and OP_CAPABILITIES[op] not in slot.capabilities:
            return CallResult(provider_id, None, "skipped", "not capable")
        skip = self._skip_error(slot)
        if skip is None:
            fetch: Callable[[], Awaitable[Any]] = functools.partial(self.call, provider_id, op, fn)
        else:
            # Skipped: serve what is cached (stale too), or join a fetch for this key that is
            # already in flight (late search results do that), but never start a call or a
            # refresh: the "fetch" fails at once when there is nothing to join.
            fetch = functools.partial(_refuse, skip)
        result: CacheResult[Any] = await self._cache.get_or_fetch(
            f"call:{provider_id}:{op}",
            call_key(op, args),
            fetch,
            ttl_s=ttl_s,
            budget_s=budget_s,
            encode=encode,
            decode=decode,
            args=args,
            refresh_stale=skip is None,
            prefer_fresh=prefer_fresh,
        )
        if result.state == "fresh":
            return CallResult(provider_id, result.value, "fresh")
        if result.state == "stale":
            return CallResult(provider_id, result.value, "stale")
        if result.state == "fetched":
            return CallResult(provider_id, result.value, "fetched")
        if result.state == "pending":
            return CallResult(provider_id, None, "pending")
        exc = result.error
        if isinstance(exc, TimeoutError):
            return CallResult(provider_id, None, "timeout", "timed out")
        if isinstance(exc, ProviderSkipped | RateLimited):
            return CallResult(provider_id, None, "skipped", _reason(exc))
        return CallResult(provider_id, None, "error", "error" if exc is None else _reason(exc))

    # -- loading -------------------------------------------------------------------------

    async def _candidates(self) -> list[tuple[str, Any, bool]]:
        """``(name, factory or entry point, is_entry_point)`` in discovery order."""
        if self._factories is not None:
            return [(name, factory, False) for name, factory in self._factories.items()]
        try:
            found = await self._bounded(asyncio.to_thread(_entry_points), self._start_timeout_s)
        except Exception as exc:
            self._log.error(
                "could not list the %s entry points (%s); no providers",
                ENTRY_POINT_GROUP,
                type(exc).__name__,
                exc_info=True,
            )
            return []
        out: list[tuple[str, Any, bool]] = []
        names: set[str] = set()
        for ep in found:
            if ep.name in names:
                self._log.warning("duplicate provider entry point %r; keeping the first", ep.name)
                continue
            names.add(ep.name)
            out.append((ep.name, ep, True))
        return out

    async def _plan(self, name: str, loader: Any, is_ep: bool) -> _Plan | None:
        try:
            return await self._plan_unsafe(name, loader, is_ep)
        except Exception:  # a bug here costs one provider, never the startup
            self._log.exception("provider %r could not be loaded; skipped", name)
            self._skip(name, name if _valid_pid(name) else None, "could not be loaded")
            return None

    async def _plan_unsafe(self, name: str, loader: Any, is_ep: bool) -> _Plan | None:
        pid_guess = name if _valid_pid(name) and name != HUB_PROVIDER else None
        if is_ep:
            try:
                target = await self._bounded(asyncio.to_thread(loader.load), self._start_timeout_s)
            except _Expired:
                self._log.error(
                    "provider entry point %r did not import within %g s; skipped",
                    name,
                    self._start_timeout_s,
                )
                self._skip(name, pid_guess, f"import timed out after {self._start_timeout_s:g} s")
                return None
            except Exception as exc:
                self._log.error(
                    "provider entry point %r could not be imported; skipped", name, exc_info=True
                )
                self._skip(name, pid_guess, f"import failed ({type(exc).__name__})")
                return None
        else:
            target = loader
        instance: Provider | None = None
        if isinstance(target, type):
            source: Any = target
        elif callable(target):
            try:
                instance = target()
            except Exception as exc:
                self._log.error("provider %r could not be created; skipped", name, exc_info=True)
                self._skip(name, pid_guess, f"could not be created ({type(exc).__name__})")
                return None
            source = instance
        else:
            self._log.error("provider entry point %r is not a provider class; skipped", name)
            self._skip(name, pid_guess, "not a provider class")
            return None
        pid = getattr(source, "id", None)
        if not isinstance(pid, str) or not _valid_pid(pid):
            self._log.error("provider %r declares an invalid id %r; skipped", name, pid)
            self._skip(name, None, f"invalid provider id {pid!r}")
            return None
        if pid == HUB_PROVIDER:
            self._log.error("provider %r declares the reserved id %r; skipped", name, pid)
            self._skip(name, None, f"reserved provider id {pid!r}")
            return None
        if pid != name:
            self._log.warning("provider entry point %r declares id %r; using %r", name, pid, pid)
        return _Plan(name=name, pid=pid, target=target, source=source, instance=instance)

    async def _start_one(self, plan: _Plan) -> None:
        try:
            await self._start_unsafe(plan)
        except Exception:  # a bug here costs one provider, never the startup
            self._log.exception("provider %r could not be started; skipped", plan.pid)
            self._skip(plan.pid, plan.pid, "could not be started")

    async def _start_unsafe(self, plan: _Plan) -> None:
        pid, source = plan.pid, plan.source
        model = getattr(source, "config_model", ProviderConfig)
        if not (isinstance(model, type) and issubclass(model, BaseModel)):
            self._log.error("provider %r: config_model is not a pydantic model; skipped", pid)
            self._skip(pid, pid, "config_model is not a pydantic model")
            return
        try:
            cfg = model.model_validate(self._config.provider_section(pid))
        except ValidationError as exc:
            details = _config_errors(exc)
            self._log.error(
                "provider %r: invalid [providers.%s] section (%s); skipped", pid, pid, details
            )
            self._skip(pid, pid, f"invalid config: {details}")
            return
        if not getattr(cfg, "enabled", True):
            self._log.info("provider %r is disabled", pid)
            self._skip(pid, pid, "disabled")
            return
        try:
            settings = _settings(source, cfg)
        except ValueError as exc:
            self._log.error("provider %r: %s; skipped", pid, exc)
            self._skip(pid, pid, f"invalid settings: {_short(str(exc))}")
            return
        provider = plan.instance
        if provider is None:
            try:
                provider = plan.target()
            except Exception as exc:
                self._log.error("provider %r could not be created; skipped", pid, exc_info=True)
                self._skip(pid, pid, f"could not be created ({type(exc).__name__})")
                return
        if provider is None:
            self._skip(pid, pid, "its factory returned None")
            return
        slot = _Slot(
            pid=pid,
            name=plan.name,
            provider=provider,
            config=cfg,
            timeout_s=settings.timeout_s,
            op_timeouts=settings.op_timeouts,
        )
        running = False
        try:
            try:
                slot.ctx = await self._context(slot, settings)
            except Exception as exc:
                self._log.error(
                    "provider %r: could not set up its context; skipped", pid, exc_info=True
                )
                self._skip(pid, pid, f"context setup failed ({type(exc).__name__})")
                return
            try:
                await self._bounded(provider.start(slot.ctx), self._start_timeout_s)
            except _Expired:
                self._log.error(
                    "provider %r did not start within %g s; skipped", pid, self._start_timeout_s
                )
                self._skip(pid, pid, f"start timed out after {self._start_timeout_s:g} s")
                return
            except Exception as exc:
                self._log.error("provider %r failed to start; skipped", pid, exc_info=True)
                self._skip(pid, pid, f"start failed ({type(exc).__name__})")
                return
            self._describe(slot)
            running = True
        finally:
            if not running:
                await self._teardown(slot, stop=slot.ctx is not None)
        self._slots[pid] = slot

    async def _context(self, slot: _Slot, settings: _Settings) -> ProviderContext:
        pid = slot.pid
        # Building a client loads CA certificates from disk: keep that off the loop.
        slot.client = await asyncio.to_thread(self._http_factory)
        http = ProviderHttpClient(
            slot.client,
            provider_id=pid,
            rate_limit_per_s=settings.rate_limit_per_s,
            host_rate_limits=settings.host_rate_limits,
            clock=self._clock,
        )
        data_dir = self._data_dir / "providers" / pid
        await asyncio.to_thread(data_dir.mkdir, parents=True, exist_ok=True)
        return ProviderContext(
            provider_id=pid,
            config=slot.config,
            http=http,
            cache=self._cache.namespaced(
                f"p:{pid}", default_ttl_s=float(self._config.cache.ttl_library_s)
            ),
            index=self._index.view(pid),
            secrets=self._secrets.view(pid),
            log=logging.getLogger(f"hub.providers.{pid}"),
            clock=self._clock,
            data_dir=data_dir,
            run_sync=self._runner,
            spawn=functools.partial(self._spawn, slot),
            notify_changed=functools.partial(self._notify_changed, pid),
        )

    def _describe(self, slot: _Slot) -> None:
        """Snapshot title, tag and capabilities from the started provider."""
        provider = slot.provider
        title = getattr(provider, "title", None)
        slot.title = title.strip() if isinstance(title, str) and title.strip() else slot.pid
        tag = getattr(provider, "tag", None)
        slot.tag = tag if isinstance(tag, str) and tag.strip() else None
        capabilities: set[Capability] = set()
        for value in getattr(provider, "capabilities", None) or ():
            try:
                capabilities.add(Capability(value))
            except ValueError:
                self._log.warning(
                    "provider %r declares an unknown capability %r; ignored", slot.pid, value
                )
        slot.capabilities = frozenset(capabilities)

    async def _teardown(self, slot: _Slot, *, stop: bool) -> None:
        """Stop a provider (best effort), cancel the tasks it spawned, close its client."""
        if stop:
            try:
                await self._bounded(slot.provider.stop(), self.stop_timeout_s)
            except _Expired:
                self._log.warning(
                    "provider %r did not stop within %g s", slot.pid, self.stop_timeout_s
                )
            except Exception:
                self._log.warning("provider %r failed to stop cleanly", slot.pid, exc_info=True)
        tasks = [t for t in slot.tasks if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=self.stop_timeout_s)
        client, slot.client = slot.client, None
        if client is not None:
            try:
                await asyncio.wait_for(client.aclose(), self.close_timeout_s)
            except Exception:
                self._log.warning(
                    "provider %r: closing its HTTP client failed", slot.pid, exc_info=True
                )

    def _skip(self, label: str, pid: str | None, reason: str) -> None:
        self._skip_log.append((label, reason))
        if pid is not None:
            self._skipped[pid] = reason

    def _reorder(self) -> None:
        running = set(self._slots)
        order = [p for p in dict.fromkeys(self._config.search.provider_priority) if p in running]
        order += sorted(running.difference(order))
        self._order = order
        self._rank = {pid: rank for rank, pid in enumerate(order)}

    async def _bounded(self, awaitable: Awaitable[T], timeout: float) -> T:
        """Await in a task of its own for at most ``timeout`` seconds. On expiry the task is
        cancelled and left behind (referenced until it ends), so a provider that ignores
        cancellation cannot hold the caller up. Raises ``_Expired`` then."""
        task = asyncio.ensure_future(awaitable)
        try:
            done, _ = await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            task.cancel()
            self._abandon(task)
            raise
        if not done:
            task.cancel()
            self._abandon(task)
            raise _Expired
        if task.cancelled():
            raise RuntimeError("cancelled from inside")
        return task.result()

    def _abandon(self, task: asyncio.Future[Any]) -> None:
        self._abandoned.add(task)

        def done(t: asyncio.Future[Any]) -> None:
            self._abandoned.discard(t)
            if not t.cancelled() and t.exception() is not None:
                self._log.debug("an abandoned provider task ended with %r", t.exception())

        task.add_done_callback(done)

    # -- services handed to providers ----------------------------------------------------

    def _spawn(
        self,
        slot: _Slot,
        coro: Coroutine[Any, Any, Any],
        name: str | None = None,
        *,
        timeout: float | None = None,
    ) -> asyncio.Task[Any]:
        """``ctx.spawn``: ``BackgroundTasks.spawn`` named ``"<id>: <name>"``, cancelled when
        the provider stops."""
        if not asyncio.iscoroutine(coro):
            raise TypeError("spawn() takes a coroutine")
        label = name or getattr(coro, "__qualname__", None) or "task"
        task = self._background.spawn(coro, name=f"{slot.pid}: {label}", timeout=timeout)
        if not task.done():
            slot.tasks.add(task)
            task.add_done_callback(slot.tasks.discard)
        return task

    def _notify_changed(self, pid: str) -> None:
        """``ctx.notify_changed``: cheap and safe to call from any thread."""
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            current: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            self._queue_change(pid)
        else:
            with contextlib.suppress(RuntimeError):  # the loop closed meanwhile
                loop.call_soon_threadsafe(self._queue_change, pid)

    def _queue_change(self, pid: str) -> None:
        if self._state in ("stopping", "stopped"):
            return
        self._dirty.add(pid)
        task = self._notifiers.get(pid)
        if task is not None and not task.done():
            return  # the delivery in progress picks this one up
        task = self._background.spawn(
            self._deliver_changes(pid), name=f"{pid}: change notification"
        )
        if task.done():
            return  # background work is shut down
        self._notifiers[pid] = task
        task.add_done_callback(functools.partial(self._notifier_done, pid))

    def _notifier_done(self, pid: str, task: asyncio.Task[Any]) -> None:
        if self._notifiers.get(pid) is task:
            del self._notifiers[pid]

    async def _deliver_changes(self, pid: str) -> None:
        while pid in self._dirty:
            # Real time on purpose: this merges bursts of notifications as they happen.
            await asyncio.sleep(self.notify_coalesce_s)
            self._dirty.discard(pid)
            try:
                await self.invalidate(pid)
            except Exception:
                self._log.warning(
                    "could not drop the cached browse results of %r", pid, exc_info=True
                )
            for listener in list(self._listeners):
                try:
                    listener(pid)
                except Exception:
                    self._log.exception("change listener %r failed for provider %r", listener, pid)
