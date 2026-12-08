"""In-memory fakes of the services in ``ProviderContext`` and ``ResolverContext``.

Provider and resolver tests use these instead of the real SQLite-backed services, so each
plugin can be tested in isolation. They follow the documented contracts in
``hub/providers/base.py`` closely enough for behaviour tests (MemoryTrackIndex matches
substrings instead of running FTS5, which is close enough for provider tests).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

import httpx

from hub.core.models import FilterField, Track, TrackFilter
from hub.core.musickeys import parse_key
from hub.core.text import join_artists, normalize_for_match, normalize_query
from hub.providers.base import (
    AuthExpired,
    ProviderContext,
    ProviderUnavailable,
    RateLimited,
    TrackIndexView,
)
from hub.resolve.base import ResolverContext

T = TypeVar("T")


class FakeClock:
    """Manually advanced clock. ``sleep`` advances time and yields to the loop once."""

    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self._t = start
        self._mono = 1000.0

    def now(self) -> datetime:
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=self._t)

    def time(self) -> float:
        return self._t

    def monotonic(self) -> float:
        return self._mono

    def advance(self, seconds: float) -> None:
        self._t += seconds
        self._mono += seconds

    async def sleep(self, seconds: float) -> None:
        self.advance(seconds)
        await asyncio.sleep(0)


class MemoryCache:
    """NamespacedCache over a dict, honouring TTLs against a clock."""

    def __init__(self, clock: FakeClock | None = None, default_ttl_s: float = 3600.0) -> None:
        self.clock = clock or FakeClock()
        self.default_ttl_s = default_ttl_s
        self.data: dict[str, tuple[Any, float]] = {}

    async def get(self, key: str) -> Any | None:
        item = self.data.get(key)
        if item is None or self.clock.time() >= item[1]:
            return None
        return item[0]

    async def set(self, key: str, value: Any, ttl_s: float | None = None) -> None:
        ttl = self.default_ttl_s if ttl_s is None else ttl_s
        self.data[key] = (value, self.clock.time() + ttl)

    async def delete(self, key: str) -> None:
        self.data.pop(key, None)

    async def keys(self, prefix: str = "") -> list[str]:
        now = self.clock.time()
        return [k for k, (_, exp) in self.data.items() if k.startswith(prefix) and now < exp]


def _search_text(t: Track) -> str:
    parts = [
        t.title,
        *t.artists,
        t.mix or "",
        *t.remixers,
        t.album or "",
        t.label or "",
        t.genre or "",
    ]
    return normalize_query(" ".join(parts))


def _bpm_str(bpm: float) -> str:
    return str(int(bpm)) if float(bpm).is_integer() else f"{bpm:.1f}"


class MemoryTrackIndex:
    """TrackIndexView over dicts. Substring matching stands in for FTS5."""

    def __init__(self) -> None:
        self.tracks: dict[str, Track] = {}
        self.members: dict[str, list[str]] = {}

    async def upsert(self, tracks: Sequence[Track]) -> None:
        for t in tracks:
            self.tracks[t.key] = t

    async def delete(self, keys: Sequence[str]) -> None:
        gone = set(keys)
        for k in gone:
            self.tracks.pop(k, None)
        for name, members in self.members.items():
            self.members[name] = [k for k in members if k not in gone]

    async def clear(self) -> None:
        self.tracks.clear()
        self.members.clear()

    async def get(self, key: str) -> Track | None:
        return self.tracks.get(key)

    async def get_many(self, keys: Sequence[str]) -> dict[str, Track]:
        return {k: self.tracks[k] for k in keys if k in self.tracks}

    async def keys(self) -> set[str]:
        return set(self.tracks)

    async def count(self) -> int:
        return len(self.tracks)

    async def search(self, text: str, limit: int = 50) -> list[Track]:
        tokens = normalize_query(text).split()
        if not tokens:
            return []
        hits = [t for t in self.tracks.values() if all(tok in _search_text(t) for tok in tokens)]
        return hits[:limit]

    async def set_collection(self, collection: str, keys: Sequence[str]) -> None:
        self.members[collection] = list(keys)

    async def collection(
        self, collection: str, offset: int = 0, limit: int | None = None
    ) -> list[Track]:
        keys = [k for k in self.members.get(collection, []) if k in self.tracks]
        keys = keys[offset:] if limit is None else keys[offset : offset + limit]
        return [self.tracks[k] for k in keys]

    async def collection_count(self, collection: str) -> int:
        return sum(1 for k in self.members.get(collection, []) if k in self.tracks)

    async def collections(self, prefix: str = "") -> dict[str, int]:
        return {
            name: sum(1 for k in keys if k in self.tracks)
            for name, keys in self.members.items()
            if name.startswith(prefix)
        }

    async def delete_collection(self, collection: str) -> None:
        self.members.pop(collection, None)

    async def find_by_isrc(self, isrc: str) -> list[Track]:
        want = isrc.strip().upper()
        return [t for t in self.tracks.values() if t.isrc and t.isrc.upper() == want]

    async def find_by_artist_title(self, artist: str, title: str, limit: int = 20) -> list[Track]:
        a, ti = normalize_for_match(artist), normalize_for_match(title)
        out = [
            t
            for t in self.tracks.values()
            if t.artists
            and normalize_for_match(t.artists[0]) == a
            and normalize_for_match(t.title) == ti
        ]
        return out[:limit]

    async def distinct_values(
        self, field: FilterField, *, text: str | None = None, limit: int = 500
    ) -> list[str]:
        pool = await self.search(text, limit=10_000) if text else list(self.tracks.values())
        values: set[str] = set()
        for t in pool:
            values.update(_field_values(t, field))
        return sorted(v for v in values if v)[:limit]

    async def filter(self, filters: Sequence[TrackFilter], limit: int = 500) -> list[Track]:
        return [t for t in self.tracks.values() if track_matches(t, filters)][:limit]


def _field_values(t: Track, field: FilterField) -> list[str]:
    if field == "genre":
        return [t.genre] if t.genre else []
    if field == "artist":
        return list(t.artists)
    if field == "album":
        return [t.album] if t.album else []
    if field == "bpm":
        return [_bpm_str(round(t.bpm))] if t.bpm else []
    return [t.key_camelot] if t.key_camelot else []


def track_matches(t: Track, filters: Sequence[TrackFilter]) -> bool:
    for f in filters:
        if f.field == "key":
            wanted = {k.camelot for k in (parse_key(v) for v in f.values) if k}
            if t.key_camelot not in wanted:
                return False
            continue
        have = {v.casefold() for v in _field_values(t, f.field)}
        if not have & {v.casefold() for v in f.values}:
            return False
    return True


class MemorySecrets:
    def __init__(self, values: Mapping[str, str] | None = None) -> None:
        self.values: dict[str, str] = dict(values or {})

    async def get(self, name: str) -> str | None:
        return self.values.get(name)

    async def set(self, name: str, value: str) -> None:
        self.values[name] = value

    async def delete(self, name: str) -> None:
        self.values.pop(name, None)


class PassthroughHttp:
    """ProviderHttp without rate limiting or retries; maps errors like the real one.
    Use it with ``respx`` to replay recorded responses."""

    def __init__(self, client: httpx.AsyncClient | None = None) -> None:
        self.client = client or httpx.AsyncClient()
        self.requests: list[httpx.Request] = []

    async def request(
        self, method: str, url: str, *, timeout: float | None = None, **kw: Any
    ) -> httpx.Response:
        try:
            resp = await self.client.request(method, url, timeout=timeout or 10.0, **kw)
        except httpx.HTTPError as exc:
            raise ProviderUnavailable(f"{type(exc).__name__}: {exc}") from exc
        self.requests.append(resp.request)
        if resp.status_code == 429:
            retry = resp.headers.get("Retry-After")
            raise RateLimited(float(retry) if retry and retry.isdigit() else None)
        if resp.status_code == 401:
            raise AuthExpired("401 from upstream")
        if resp.status_code >= 500:
            raise ProviderUnavailable(f"upstream {resp.status_code}")
        return resp

    async def get(self, url: str, **kw: Any) -> httpx.Response:
        return await self.request("GET", url, **kw)

    async def post(self, url: str, **kw: Any) -> httpx.Response:
        return await self.request("POST", url, **kw)

    async def aclose(self) -> None:
        await self.client.aclose()


async def thread_runner(
    fn: Callable[..., T], /, *args: Any, timeout: float | None = None, **kwargs: Any
) -> T:
    return await asyncio.wait_for(asyncio.to_thread(fn, *args, **kwargs), timeout)


def make_provider_context(
    provider_id: str,
    config: Any,
    data_dir: Path,
    *,
    http: Any = None,
    cache: MemoryCache | None = None,
    index: TrackIndexView | None = None,
    secrets: MemorySecrets | None = None,
    clock: FakeClock | None = None,
) -> ProviderContext:
    clock = clock or FakeClock()
    data_dir.mkdir(parents=True, exist_ok=True)
    return ProviderContext(
        provider_id=provider_id,
        config=config,
        http=http or PassthroughHttp(),
        cache=cache or MemoryCache(clock),
        index=index or MemoryTrackIndex(),
        secrets=secrets or MemorySecrets(),
        log=logging.getLogger(f"test.provider.{provider_id}"),
        clock=clock,
        data_dir=data_dir,
        run_sync=thread_runner,
    )


def make_resolver_context(
    resolver_id: str,
    config: Any,
    data_dir: Path,
    *,
    indexes: Mapping[str, TrackIndexView] | None = None,
    clock: FakeClock | None = None,
) -> ResolverContext:
    data_dir.mkdir(parents=True, exist_ok=True)
    indexes = dict(indexes or {})
    return ResolverContext(
        resolver_id=resolver_id,
        config=config,
        log=logging.getLogger(f"test.resolver.{resolver_id}"),
        clock=clock or FakeClock(),
        data_dir=data_dir,
        run_sync=thread_runner,
        index_for=indexes.get,
    )


def sample_track(provider: str = "test", key: str = "1", **overrides: Any) -> Track:
    fields: dict[str, Any] = {
        "provider": provider,
        "key": key,
        "title": f"Track {key}",
        "artists": ["Artist"],
    }
    fields.update(overrides)
    return Track(**fields)


def display_artist(t: Track) -> str:
    return join_artists(t.artists)
