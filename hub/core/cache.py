"""Provider call cache: JSON values in SQLite with a TTL, stale-while-revalidate, and a
small in-memory LRU of decoded values in front.

Two users:

- The registry caches every provider call under ``namespace = "call:<provider>:<op>"`` and
  ``key = call_key(normalized args)`` via ``get_or_fetch``. TTLs start at: search 24 h,
  charts 6 h, library 1 h, artwork 30 days (``CacheConfig``).
- Each provider gets ``namespaced("p:<provider>")`` as ``ProviderContext.cache``.

Freshness: an entry is *fresh* until ``fresh_until`` (created + TTL), then *stale* but still
served until ``stale_until`` (created + TTL + ``stale_grace_s``), then gone. Stale entries
are what keeps browsing alive during provider outages.

Values handed out (including from the LRU) are shared objects: treat them as immutable.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Generic, Literal, TypeVar

from hub.core.background import BackgroundTasks, SingleFlight
from hub.core.clock import Clock
from hub.providers.base import NamespacedCache
from hub.storage.db import Database

T = TypeVar("T")

CacheState = Literal["fresh", "stale", "fetched", "pending", "error"]

log = logging.getLogger(__name__)

# Rows deleted per statement by gc(), so a big sweep never holds the write lock for long.
_GC_BATCH = 2000

# Errors that mean "the cache could not be read": treated as a miss, never raised to an RPC.
_READ_ERRORS = (sqlite3.Error, ValueError, RuntimeError)

_UPSERT_SQL = (
    "INSERT INTO cache (namespace, key, value, args, created_at, fresh_until, stale_until)"
    " VALUES (?, ?, ?, ?, ?, ?, ?)"
    " ON CONFLICT (namespace, key) DO UPDATE SET value = excluded.value,"
    " args = excluded.args, created_at = excluded.created_at,"
    " fresh_until = excluded.fresh_until, stale_until = excluded.stale_until"
)


def call_key(op: str, args: Any) -> str:
    """Stable cache key for a call: ``op`` plus the SHA-256 of the canonical JSON of
    ``args`` (sorted keys, no whitespace). Normalize args (e.g. the query) before calling."""
    blob = json.dumps(args, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return f"{op}:{hashlib.sha256(blob.encode('utf-8')).hexdigest()[:40]}"


@dataclass(frozen=True)
class CacheEntry:
    value: Any  # JSON-decoded
    created_at: float
    fresh_until: float
    stale_until: float

    def is_fresh(self, now: float) -> bool:
        return now < self.fresh_until

    def is_usable(self, now: float) -> bool:
        return now < self.stale_until


@dataclass(frozen=True)
class CacheResult(Generic[T]):
    """Outcome of ``get_or_fetch``.

    - ``fresh``: cached and fresh. ``stale``: cached but past its TTL; a refresh was started.
    - ``fetched``: not cached; fetched within the budget and stored.
    - ``pending``: not cached and the budget ran out; the fetch continues in the background
      and will store its result. ``value`` is None.
    - ``error``: not cached and the fetch failed (``error`` holds the exception).
    """

    value: T | None
    state: CacheState
    error: BaseException | None = None

    @property
    def has_value(self) -> bool:
        return self.state in ("fresh", "stale", "fetched")


@dataclass(eq=False)
class _MemItem:
    """One LRU slot: the stored entry plus the last ``decode`` result for it, so repeated
    hits with the same decoder cost neither ``json.loads`` nor model validation."""

    entry: CacheEntry
    decoder: Callable[[Any], Any] | None = None
    decoded: Any = None


def _to_json(value: Any) -> str:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        # Lone surrogates cannot be stored as UTF-8 text; ASCII escapes round-trip them.
        text = json.dumps(value, separators=(",", ":"))
    return text


def _args_json(args: Any) -> str | None:
    if args is None:
        return None
    try:
        return json.dumps(args, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        return None  # debugging aid only; never fail a store over it


def _copy_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _copy_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy_json(v) for v in value]
    return value


def _describe(exc: BaseException) -> str:
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


class Cache:
    def __init__(
        self,
        db: Database,
        clock: Clock,
        background: BackgroundTasks,
        *,
        memory_items: int = 512,
        stale_grace_s: float = 30 * 24 * 3600,
    ) -> None:
        self._db = db
        self._clock = clock
        self._background = background
        self._memory_items = max(0, memory_items)
        self._stale_grace_s = max(0.0, stale_grace_s)
        self._mem: OrderedDict[tuple[str, str], _MemItem] = OrderedDict()
        self._flight = SingleFlight()
        self._refreshing: set[tuple[str, str]] = set()
        self._adopted: set[asyncio.Task[Any]] = set()
        # Bumped before and after every write. A database read only populates the LRU when
        # no write started or finished while it ran, so a slow read can never put an older
        # value in memory after a concurrent set() has put the newer one there.
        self._writes = 0

    # -- in-memory LRU -------------------------------------------------------------------

    def _mem_get(self, fk: tuple[str, str], now: float) -> _MemItem | None:
        item = self._mem.get(fk)
        if item is None:
            return None
        if not item.entry.is_usable(now):
            del self._mem[fk]
            return None
        self._mem.move_to_end(fk)
        return item

    def _remember(self, fk: tuple[str, str], item: _MemItem) -> None:
        if self._memory_items <= 0:
            return
        self._mem[fk] = item
        self._mem.move_to_end(fk)
        while len(self._mem) > self._memory_items:
            self._mem.popitem(last=False)

    async def _load(self, namespace: str, key: str, now: float) -> _MemItem | None:
        """The usable entry from memory, else from the database. Raises on read errors."""
        fk = (namespace, key)
        item = self._mem_get(fk, now)
        if item is not None:
            return item
        writes = self._writes
        row = await self._db.fetchone(
            "SELECT value, created_at, fresh_until, stale_until FROM cache"
            " WHERE namespace = ? AND key = ?",
            (namespace, key),
        )
        if writes != self._writes:
            # A write landed while we were reading (e.g. a single-flight fetch that just
            # stored its result): memory holds the newest state.
            newer = self._mem_get(fk, now)
            if newer is not None:
                return newer
        if row is None or not now < row["stale_until"]:
            return None
        entry = CacheEntry(
            value=json.loads(row["value"]),
            created_at=row["created_at"],
            fresh_until=row["fresh_until"],
            stale_until=row["stale_until"],
        )
        item = _MemItem(entry)
        if writes == self._writes:
            self._remember(fk, item)
        return item

    async def _load_safe(self, namespace: str, key: str, now: float) -> _MemItem | None:
        try:
            return await self._load(namespace, key, now)
        except _READ_ERRORS as exc:
            log.warning(
                "cache read %s/%s failed (%s); treating as a miss", namespace, key, _describe(exc)
            )
            return None

    def _decoded(
        self, fk: tuple[str, str], item: _MemItem, decode: Callable[[Any], T]
    ) -> tuple[T | None, bool]:
        """``(value, True)``, or ``(None, False)`` when the stored data no longer decodes
        (e.g. after a model change); the caller then treats it as a miss and refetches."""
        if item.decoder is not None and item.decoder == decode:
            return item.decoded, True
        try:
            value = decode(item.entry.value)
        except Exception as exc:
            log.warning(
                "cache %s/%s: stored value does not decode (%s)", fk[0], fk[1], _describe(exc)
            )
            if self._mem.get(fk) is item:
                del self._mem[fk]
            return None, False
        item.decoder = decode
        item.decoded = value
        return value, True

    # -- plain key-value API -------------------------------------------------------------

    async def get_entry(self, namespace: str, key: str) -> CacheEntry | None:
        """The entry if still usable (fresh or stale), else None."""
        item = await self._load_safe(namespace, key, self._clock.time())
        return None if item is None else item.entry

    async def set(
        self,
        namespace: str,
        key: str,
        value: Any,
        *,
        ttl_s: float,
        stale_s: float | None = None,
        args: Any = None,
    ) -> None:
        """Store a JSON-serializable value. ``stale_s`` defaults to ``stale_grace_s``."""
        text = _to_json(value)
        # Memory holds the JSON round trip, so it matches what a later database read
        # returns (tuples become lists, ...) and the caller's object is not shared.
        stored = json.loads(text)
        now = self._clock.time()
        fresh_until = now + max(0.0, ttl_s)
        stale_until = fresh_until + (self._stale_grace_s if stale_s is None else max(0.0, stale_s))
        fk = (namespace, key)
        self._writes += 1
        self._mem.pop(fk, None)
        try:
            await self._db.execute(
                _UPSERT_SQL,
                (namespace, key, text, _args_json(args), now, fresh_until, stale_until),
            )
        finally:
            self._writes += 1
        entry = CacheEntry(stored, now, fresh_until, stale_until)
        if entry.is_usable(now):
            self._remember(fk, _MemItem(entry))

    async def delete(self, namespace: str, key: str) -> None:
        fk = (namespace, key)
        self._writes += 1
        self._mem.pop(fk, None)
        try:
            await self._db.execute(
                "DELETE FROM cache WHERE namespace = ? AND key = ?", (namespace, key)
            )
        finally:
            self._writes += 1

    async def keys(self, namespace: str, prefix: str = "") -> list[str]:
        """Usable keys of ``namespace`` that start with ``prefix``."""
        return await self._keys(namespace, prefix, fresh_only=False)

    async def _keys(self, namespace: str, prefix: str, *, fresh_only: bool) -> list[str]:
        column = "fresh_until" if fresh_only else "stale_until"
        sql = f"SELECT key FROM cache WHERE namespace = ? AND {column} > ?"
        params: list[Any] = [namespace, self._clock.time()]
        if prefix:
            # substr() counts characters like len(), and unlike LIKE/GLOB has no wildcards.
            sql += " AND substr(key, 1, ?) = ?"
            params += [len(prefix), prefix]
        rows = await self._db.fetchall(sql, params)
        return [row[0] for row in rows]

    async def gc(self) -> int:
        """Delete rows past ``stale_until``; returns how many."""
        now = self._clock.time()
        deleted = 0
        self._writes += 1
        try:
            while True:
                result = await self._db.execute(
                    "DELETE FROM cache WHERE (namespace, key) IN"
                    " (SELECT namespace, key FROM cache WHERE stale_until <= ? LIMIT ?)",
                    (now, _GC_BATCH),
                )
                count = max(0, result.rowcount)
                deleted += count
                if count < _GC_BATCH:
                    break
        finally:
            self._writes += 1
        for fk in [fk for fk, item in self._mem.items() if not item.entry.is_usable(now)]:
            del self._mem[fk]
        return deleted

    def namespaced(self, namespace: str, *, default_ttl_s: float) -> NamespacedCache:
        """The view handed to a provider as ``ProviderContext.cache``. Its ``get`` returns
        only *fresh* values (providers manage their own state; SWR is the core's job)."""
        return _NamespacedView(self, namespace, default_ttl_s)

    # -- read-through ----------------------------------------------------------------------

    async def get_or_fetch(
        self,
        namespace: str,
        key: str,
        fetch: Callable[[], Awaitable[T]],
        *,
        ttl_s: float | Callable[[T], float],
        budget_s: float | None,
        encode: Callable[[T], Any] = lambda v: v,
        decode: Callable[[Any], T] = lambda v: v,
        args: Any = None,
        refresh_stale: bool = True,
        prefer_fresh: bool = False,
    ) -> CacheResult[T]:
        """Stale-while-revalidate read-through with single flight.

        - Fresh hit: return it.
        - Stale hit: return it now and (if ``refresh_stale``) start one background refresh.
          With ``prefer_fresh`` (and ``refresh_stale``) it fetches instead, joining a
          refresh in flight, like a miss; the stale value is still returned (``stale``)
          when that fails or is not done within ``budget_s``.
        - Miss: start the fetch (or join the in-flight one for this key) and wait up to
          ``budget_s`` (None: wait for completion). On timeout return ``pending``; the
          fetch keeps running, shielded, and stores its result when it lands.

        ``ttl_s`` may be a function of the fetched value (providers can ask for a different
        TTL per result). ``encode`` turns a value into JSON-able data for storage and
        ``decode`` turns stored data back into a value. A failed fetch is never cached; a
        failed background refresh keeps the stale entry.
        """
        fk = (namespace, key)
        now = self._clock.time()
        item = await self._load_safe(namespace, key, now)
        stale: CacheResult[T] | None = None
        if item is not None:
            value, ok = self._decoded(fk, item, decode)
            if ok:
                if item.entry.is_fresh(now):
                    return CacheResult(value, "fresh")
                if not (prefer_fresh and refresh_stale):
                    if refresh_stale:
                        self._schedule_refresh(fk, fetch, ttl_s, encode, args)
                    return CacheResult(value, "stale")
                stale = CacheResult(value, "stale")

        task = self._flight.task(fk, lambda: self._fetch_and_store(fk, fetch, ttl_s, encode, args))
        timeout = None if budget_s is None else max(0.0, budget_s)
        try:
            # asyncio.wait never cancels what it waits on: neither a timeout nor this
            # caller's cancellation touches the shared fetch.
            done, _pending = await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            self._adopt(fk, task)
            raise
        if not done:
            self._adopt(fk, task)
            return stale or CacheResult(None, "pending")
        if task.cancelled():
            return stale or CacheResult(None, "error", asyncio.CancelledError())
        exc = task.exception()
        if exc is not None:
            return stale or CacheResult(None, "error", exc)
        return CacheResult(task.result(), "fetched")

    async def _fetch_and_store(
        self,
        fk: tuple[str, str],
        fetch: Callable[[], Awaitable[T]],
        ttl_s: float | Callable[[T], float],
        encode: Callable[[T], Any],
        args: Any,
    ) -> T:
        value = await fetch()
        try:
            ttl = ttl_s(value) if callable(ttl_s) else ttl_s
            await self.set(fk[0], fk[1], encode(value), ttl_s=float(ttl), args=args)
        except Exception:
            # The caller still gets the value; it is just not cached this time.
            log.exception("cache %s/%s: could not store the fetched value", fk[0], fk[1])
        return value

    def _schedule_refresh(
        self,
        fk: tuple[str, str],
        fetch: Callable[[], Awaitable[T]],
        ttl_s: float | Callable[[T], float],
        encode: Callable[[T], Any],
        args: Any,
    ) -> None:
        if fk in self._refreshing or self._flight.in_flight(fk):
            return
        self._refreshing.add(fk)
        task = self._background.spawn(
            self._refresh(fk, fetch, ttl_s, encode, args),
            name=f"cache-refresh {fk[0]} {fk[1]}",
        )
        task.add_done_callback(lambda _t: self._refreshing.discard(fk))

    async def _refresh(
        self,
        fk: tuple[str, str],
        fetch: Callable[[], Awaitable[T]],
        ttl_s: float | Callable[[T], float],
        encode: Callable[[T], Any],
        args: Any,
    ) -> None:
        # The refresh may have waited for a background slot; skip it if someone else
        # stored a fresh value meanwhile.
        entry = await self.get_entry(*fk)
        if entry is not None and entry.is_fresh(self._clock.time()):
            return
        task = self._flight.task(fk, lambda: self._fetch_and_store(fk, fetch, ttl_s, encode, args))
        await self._await_flight(fk, task, "refresh failed, keeping the stale entry")

    def _adopt(self, fk: tuple[str, str], task: asyncio.Task[Any]) -> None:
        """Hand a fetch that outlives its caller to ``BackgroundTasks``, so ``wait_idle()``
        covers it and ``close()`` cancels it."""
        if task.done() or task in self._adopted:
            return
        self._adopted.add(task)
        task.add_done_callback(self._adopted.discard)
        watcher = self._background.spawn(
            self._await_flight(fk, task, "background fetch failed"),
            name=f"cache-fetch {fk[0]} {fk[1]}",
        )
        # Only close() cancels background work (possibly before the watcher ever ran, or
        # already, when background work is closed): take the fetch down with it.
        watcher.add_done_callback(lambda w: task.cancel() if w.cancelled() else None)

    async def _await_flight(self, fk: tuple[str, str], task: asyncio.Task[Any], what: str) -> None:
        try:
            # asyncio.wait: the fetch's own failure or cancellation is reported below, and
            # only this watcher being cancelled (close()) raises here.
            await asyncio.wait({task})
        except asyncio.CancelledError:
            task.cancel()
            raise
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.warning("cache %s/%s: %s (%s)", fk[0], fk[1], what, _describe(exc))


class _NamespacedView:
    """``NamespacedCache`` over one namespace. Rows are written without a stale grace, so
    "usable" and "fresh" coincide: ``keys()`` lists exactly what ``get()`` returns."""

    def __init__(self, cache: Cache, namespace: str, default_ttl_s: float) -> None:
        self._cache = cache
        self._namespace = namespace
        self._default_ttl_s = default_ttl_s

    async def get(self, key: str) -> Any | None:
        entry = await self._cache.get_entry(self._namespace, key)
        if entry is None or not entry.is_fresh(self._cache._clock.time()):
            return None
        # Providers may mutate what they get back; a copy keeps the shared LRU intact.
        return _copy_json(entry.value)

    async def set(self, key: str, value: Any, ttl_s: float | None = None) -> None:
        ttl = self._default_ttl_s if ttl_s is None else ttl_s
        await self._cache.set(self._namespace, key, value, ttl_s=ttl, stale_s=0.0)

    async def delete(self, key: str) -> None:
        await self._cache.delete(self._namespace, key)

    async def keys(self, prefix: str = "") -> list[str]:
        return await self._cache._keys(self._namespace, prefix, fresh_only=True)
