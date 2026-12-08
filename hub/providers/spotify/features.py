"""BPM and key for Spotify tracks: audio features, fetched in the background.

Spotify's track objects carry neither tempo nor key. ``AudioFeatures`` fills them from,
in this order:

1. Spotify's own ``GET /v1/audio-features?ids=...`` (up to 100 ids) when logged in and
   ``audio_features = "auto"``. Spotify answers 403 for apps created after 2024-11-27;
   that is remembered per client id in ``ctx.cache`` (``OFFICIAL_UNAVAILABLE_TTL_S``) and
   the endpoint is not asked again.
2. ReccoBeats (``reccobeats = true``): ``GET https://api.reccobeats.com/v1/audio-features
   ?ids=<spotify ids>``, free and without a key, at most 40 ids per request (it answers
   400 "size must be between 1 and 40" above that; checked 2026-10-25). Entries map back
   to the Spotify id through their ``href`` (``https://open.spotify.com/track/<id>``);
   the order is not guaranteed and unknown ids are simply absent. Its rate limits are not
   published (a 429 with ``Retry-After``), so the host gets a polite token bucket
   (``RECCOBEATS_RATE_PER_S``) through ``ctx.http``.
3. TODO: Spotify's web-player data (the GraphQL ``getTrack``/audio-analysis paths the
   web client could read) as a third source, once the web-player token works again (its
   TOTP secret is outdated as of 2026-10-25). It would slot in after ReccoBeats in
   ``_fetch``, for the ids still missing.

Nothing here ever slows a search or a browse: ``annotate`` applies what is known (an
in-memory memo, then ``ctx.cache`` within ``CACHE_READ_BUDGET_S``) and queues the rest
for one background worker (``ctx.spawn``). Queued ids are deduplicated across concurrent
callers; ``fill`` lets the library sync wait for the ids it needs. Results land in
``ctx.cache`` (``FOUND_TTL_S``; ids no source knows for ``MISS_TTL_S``) and are handed to
``on_landed`` (the provider writes them into its index); ``on_idle`` runs when the queue
has drained.

Conversion: ``tempo`` is the BPM (unrounded; the core rounds for display and filters);
the pitch class ``key`` (0 = C ... 11 = B, -1 = unknown) with ``mode`` (1 major,
0 minor) becomes a ``MusicalKey`` (Camelot). The track's ``extras["bpm_source"]`` and
``extras["key_source"]`` name where each value came from (``"spotify"`` or
``"reccobeats"``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from hub.core.models import Track
from hub.core.musickeys import MusicalKey, parse_key
from hub.providers.base import ProviderContext, ProviderError, RateLimited
from hub.providers.spotify.api import AccessDenied, SpotifyApi
from hub.providers.spotify.mapping import TRACK_URI_PREFIX, track_id_from_uri

Source = Literal["spotify", "reccobeats"]

RECCOBEATS_URL = "https://api.reccobeats.com/v1/audio-features"
RECCOBEATS_HOST = "api.reccobeats.com"
RECCOBEATS_MAX_BATCH = 40  # the API refuses more ids per request
RECCOBEATS_RATE_PER_S = 2.0
OFFICIAL_MAX_BATCH = 100

CACHE_PREFIX = "features:"  # + Spotify track id -> {"bpm", "key", "source"} or {"miss": true}
OFFICIAL_STATE_PREFIX = "features-official:"  # + client id -> {"status": 403}
FOUND_TTL_S = 90 * 24 * 3600.0
MISS_TTL_S = 7 * 24 * 3600.0
OFFICIAL_UNAVAILABLE_TTL_S = 180 * 24 * 3600.0
DEFAULT_COOLDOWN_S = 60.0  # after a 429 without Retry-After
CACHE_READ_BUDGET_S = 0.1  # what annotate() may spend reading ctx.cache
MEMO_SIZE = 50_000

_PITCH_NAMES = ("C", "C#", "D", "D#", "E", "F", "F#", "G", "G#", "A", "A#", "B")


@dataclass(frozen=True)
class Features:
    bpm: float | None
    key: MusicalKey | None
    source: Source

    @property
    def empty(self) -> bool:
        return self.bpm is None and self.key is None

    def dump(self) -> dict[str, Any]:
        return {
            "bpm": self.bpm,
            "key": self.key.camelot if self.key is not None else None,
            "source": self.source,
        }


# None in the memo: no source knows the track (a miss).
Known = Features | None


# --------------------------------------------------------------------------------------
# Conversion
# --------------------------------------------------------------------------------------


def key_from_pitch_class(key: Any, mode: Any) -> MusicalKey | None:
    """Spotify's pitch class (0 = C ... 11 = B; -1 unknown) and mode (1 major, 0 minor)
    as a ``MusicalKey``; None when either is unknown or out of range."""
    if isinstance(key, bool) or not isinstance(key, int) or not 0 <= key <= 11:
        return None
    if isinstance(mode, bool) or mode not in (0, 1):
        return None
    return parse_key(f"{_PITCH_NAMES[key]} {'maj' if mode == 1 else 'min'}")


def tempo_bpm(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    tempo = float(value)
    return tempo if math.isfinite(tempo) and 0 < tempo < 1000 else None


def parse_entry(obj: Any, source: Source) -> Features | None:
    """One audio-features object (Spotify's or ReccoBeats', same field names)."""
    if not isinstance(obj, dict):
        return None
    return Features(
        bpm=tempo_bpm(obj.get("tempo")),
        key=key_from_pitch_class(obj.get("key"), obj.get("mode")),
        source=source,
    )


def parse_reccobeats(body: Any, wanted: Iterable[str]) -> dict[str, Features]:
    """ReccoBeats' ``{"content": [...]}`` by Spotify id (from each entry's ``href``),
    for the ``wanted`` ids only."""
    want = set(wanted)
    items = body.get("content") if isinstance(body, dict) else None
    out: dict[str, Features] = {}
    for item in items if isinstance(items, list) else ():
        tid = track_id_from_uri(item.get("href")) if isinstance(item, dict) else None
        if tid is None or tid not in want or tid in out:
            continue
        features = parse_entry(item, "reccobeats")
        if features is not None:
            out[tid] = features
    return out


def parse_official(body: Any, wanted: Iterable[str]) -> dict[str, Features]:
    """Spotify's ``{"audio_features": [...]}`` (entries may be null) by track id."""
    want = set(wanted)
    items = body.get("audio_features") if isinstance(body, dict) else body
    out: dict[str, Features] = {}
    for item in items if isinstance(items, list) else ():
        if not isinstance(item, dict):
            continue
        tid = track_id_from_uri(item.get("id")) or track_id_from_uri(item.get("uri"))
        if tid is None or tid not in want or tid in out:
            continue
        features = parse_entry(item, "spotify")
        if features is not None:
            out[tid] = features
    return out


def load_cached(value: Any) -> Known | Literal[False]:
    """A ``ctx.cache`` value back: Features, None for a recorded miss, False if unusable."""
    if not isinstance(value, dict):
        return False
    if value.get("miss") is True:
        return None
    source = value.get("source")
    if source not in ("spotify", "reccobeats"):
        return False
    key = value.get("key")
    return Features(
        bpm=tempo_bpm(value.get("bpm")),
        key=parse_key(key) if isinstance(key, str) else None,
        source=source,
    )


def wants_features(track: Track) -> bool:
    """A catalog track whose BPM and key were never filled."""
    return (
        track.key.startswith(TRACK_URI_PREFIX)
        and track.bpm is None
        and track.key_camelot is None
        and track.key_text is None
        and "bpm_source" not in track.extras
        and "key_source" not in track.extras
    )


def apply_features(track: Track, features: Features | None) -> Track:
    """``track`` with the BPM and key it lacks taken from ``features``, and their source in
    ``extras``. Values the track already has win."""
    if features is None:
        return track
    update: dict[str, Any] = {}
    extras = dict(track.extras)
    if track.bpm is None and features.bpm is not None:
        update["bpm"] = features.bpm
        extras["bpm_source"] = features.source
    if track.key_camelot is None and track.key_text is None and features.key is not None:
        update["key_camelot"] = features.key.camelot
        update["key_text"] = features.key.text
        extras["key_source"] = features.source
    if not update:
        return track
    update["extras"] = extras
    return track.model_copy(update=update)


def carry_features(fresh: Track, stored: Track | None) -> Track:
    """``fresh`` (a resynced copy without BPM or key) with the values ``stored`` had."""
    if stored is None or not wants_features(fresh):
        return fresh
    update: dict[str, Any] = {}
    extras = dict(fresh.extras)
    if stored.bpm is not None:
        update["bpm"] = stored.bpm
        if "bpm_source" in stored.extras:
            extras["bpm_source"] = stored.extras["bpm_source"]
    if stored.key_camelot is not None or stored.key_text is not None:
        update["key_camelot"] = stored.key_camelot
        update["key_text"] = stored.key_text
        if "key_source" in stored.extras:
            extras["key_source"] = stored.extras["key_source"]
    if not update:
        return fresh
    update["extras"] = extras
    return fresh.model_copy(update=update)


# --------------------------------------------------------------------------------------
# The service
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class FeaturesSettings:
    official: bool = True  # audio_features = "auto"
    reccobeats: bool = True
    batch_size: int = RECCOBEATS_MAX_BATCH
    timeout_s: float = 10.0


Landed = Callable[[dict[str, Features]], Awaitable[None]]


class AudioFeatures:
    """See the module docs. ``official()`` returns the logged-in Web API client or None;
    ``client_id()`` the current client id (the 403 is remembered per client id)."""

    def __init__(
        self,
        ctx: ProviderContext,
        settings: FeaturesSettings,
        *,
        official: Callable[[], SpotifyApi | None],
        client_id: Callable[[], str | None],
        on_landed: Landed | None = None,
        on_idle: Callable[[], None] | None = None,
    ) -> None:
        self._ctx = ctx
        self.settings = settings
        self._official = official
        self._client_id = client_id
        self._on_landed = on_landed
        self._on_idle = on_idle
        self._log: logging.Logger = ctx.log
        self._memo: OrderedDict[str, Known] = OrderedDict()
        self._futures: dict[str, asyncio.Future[Known]] = {}  # queued or in flight
        self._queue: list[str] = []
        self._worker: asyncio.Task[Any] | None = None
        self._official_refused: dict[str, bool] = {}  # client id -> 403 remembered
        self._paused_until = 0.0  # clock.monotonic(), after a 429
        self.problem: str | None = None  # the last fetch failure, for health
        self.fetches = 0  # HTTP requests made (diagnostics and tests)

    # -- public ---------------------------------------------------------------------------

    @property
    def enabled(self) -> bool:
        return self.settings.official or self.settings.reccobeats

    def known(self, track_id: str) -> Known | Literal[False]:
        """The memo's answer: Features, None for a miss, False when not known yet."""
        if track_id not in self._memo:
            return False
        self._memo.move_to_end(track_id)
        return self._memo[track_id]

    async def annotate(
        self, tracks: Sequence[Track], *, budget_s: float = CACHE_READ_BUDGET_S
    ) -> tuple[list[Track], int]:
        """``tracks`` with every known BPM and key applied, plus how many tracks still
        wait for theirs (queued for the background worker). Never waits for HTTP; reads
        ``ctx.cache`` for at most ``budget_s``."""
        if not self.enabled:
            return list(tracks), 0
        unknown: list[str] = []
        for track in tracks:
            tid = _wanted_id(track)
            if tid is not None and self.known(tid) is False and tid not in unknown:
                unknown.append(tid)
        if unknown and budget_s > 0:
            await self._read_cache(unknown, budget_s=budget_s)
        out: list[Track] = []
        pending: list[str] = []
        for track in tracks:
            tid = _wanted_id(track)
            if tid is None:
                out.append(track)
                continue
            known = self.known(tid)
            if known is False:
                pending.append(tid)
                out.append(track)
            else:
                out.append(apply_features(track, known))
        self.schedule(pending)
        return out, len(pending)

    def schedule(self, ids: Iterable[str]) -> None:
        """Queue ids for the background worker (deduplicated; no-op while paused)."""
        self._request(ids)

    async def fill(self, ids: Iterable[str]) -> dict[str, Features]:
        """Fetch what is not known yet and wait for it; returns every id's Features that
        is known by then (misses and failures are left out)."""
        wanted = [i for i in dict.fromkeys(ids) if i]
        if not self.enabled or not wanted:
            return {}
        await self._read_cache([i for i in wanted if self.known(i) is False], budget_s=None)
        futures = self._request(i for i in wanted if self.known(i) is False)
        if futures:
            await asyncio.gather(*futures, return_exceptions=True)
        out: dict[str, Features] = {}
        for tid in wanted:
            known = self.known(tid)
            if isinstance(known, Features) and not known.empty:
                out[tid] = known
        return out

    async def official_refused(self) -> bool:
        """Spotify's endpoint answered 403 for the current client id (remembered)."""
        cid = self._client_id()
        if cid is None:
            return False
        if cid not in self._official_refused:
            raw = await self._cache_get(OFFICIAL_STATE_PREFIX + cid)
            self._official_refused[cid] = isinstance(raw, dict) and raw.get("status") == 403
        return self._official_refused[cid]

    def health_note(self) -> str | None:
        """One line for the provider's health, or None when there is nothing to say."""
        if not self.enabled:
            return None
        cid = self._client_id()
        refused = cid is not None and self._official_refused.get(cid, False)
        if self.problem is not None:
            return f"BPM/key: {self.problem}"
        if refused and self.settings.official:
            if self.settings.reccobeats:
                return (
                    "BPM/key from ReccoBeats: Spotify's audio-features endpoint refuses "
                    "this app (HTTP 403, apps created after 2024-11-27)"
                )
            return (
                "no BPM/key: Spotify's audio-features endpoint refuses this app (HTTP 403) "
                "and reccobeats is off"
            )
        return None

    async def wait_idle(self, timeout: float | None = None) -> None:
        """Wait until the background worker has drained its queue (tests, diagnostics)."""
        worker = self._worker
        if worker is not None and not worker.done():
            await asyncio.wait_for(asyncio.shield(worker), timeout)

    async def aclose(self) -> None:
        worker, self._worker = self._worker, None
        if worker is not None and not worker.done():
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await worker
        self._resolve_all_pending()

    # -- queueing -------------------------------------------------------------------------

    def _request(self, ids: Iterable[str]) -> list[asyncio.Future[Known]]:
        if not self.enabled or self._ctx.clock.monotonic() < self._paused_until:
            return []
        loop = asyncio.get_running_loop()
        futures: list[asyncio.Future[Known]] = []
        for tid in ids:
            fut = self._futures.get(tid)
            if fut is None:
                if self.known(tid) is not False:
                    continue
                fut = loop.create_future()
                self._futures[tid] = fut
                self._queue.append(tid)
            futures.append(fut)
        if self._queue and (self._worker is None or self._worker.done()):
            self._worker = self._start_worker()
        return futures

    def _start_worker(self) -> asyncio.Task[Any]:
        spawn = self._ctx.spawn
        if spawn is not None:
            return spawn(self._drain(), name="audio features")
        return asyncio.create_task(self._drain(), name="spotify-audio-features")

    async def _drain(self) -> None:
        landed_any = False
        try:
            while self._queue:
                size = OFFICIAL_MAX_BATCH if await self._official_usable() else self._batch()
                batch, self._queue = self._queue[:size], self._queue[size:]
                try:
                    found = await self._resolve(batch)
                except RateLimited as exc:
                    wait = exc.retry_after if exc.retry_after else DEFAULT_COOLDOWN_S
                    self._paused_until = self._ctx.clock.monotonic() + wait
                    self._note(f"ReccoBeats rate limited; next try in {math.ceil(wait)} s")
                    self._resolve_all_pending()
                    break
                except Exception:
                    self._log.warning("spotify: audio features batch failed", exc_info=True)
                    found = {}
                finally:
                    for tid in batch:  # unresolved ones (a failure) are not remembered
                        fut = self._futures.pop(tid, None)
                        if fut is not None and not fut.done():
                            fut.set_result(self._memo.get(tid))
                if found and self._on_landed is not None:
                    landed_any = True
                    try:
                        await self._on_landed(found)
                    except Exception:
                        self._log.warning("spotify: storing audio features failed", exc_info=True)
        finally:
            if landed_any and self._on_idle is not None:
                try:
                    self._on_idle()
                except Exception:
                    self._log.warning("spotify: audio features callback failed", exc_info=True)

    def _resolve_all_pending(self) -> None:
        self._queue = []
        futures, self._futures = self._futures, {}
        for fut in futures.values():
            if not fut.done():
                fut.set_result(None)

    def _batch(self) -> int:
        return max(1, min(self.settings.batch_size, RECCOBEATS_MAX_BATCH))

    # -- fetching -------------------------------------------------------------------------

    async def _resolve(self, ids: list[str]) -> dict[str, Features]:
        """Cache, then Spotify, then ReccoBeats for one batch; returns the found ones."""
        await self._read_cache(ids, budget_s=None)
        found: dict[str, Features] = {}
        for tid in ids:
            known = self.known(tid)
            if isinstance(known, Features):
                found[tid] = known
        missing = [tid for tid in ids if self.known(tid) is False]
        if not missing:
            return found
        settled: set[str] = set()  # asked a source that answered: absent means a miss
        if await self._official_usable():
            try:
                official = await self._fetch_official(missing)
            except AccessDenied:
                await self._remember_refusal()
            except ProviderError as exc:
                self._log.info("spotify: audio features from the Web API failed: %s", exc)
            else:
                found.update(await self._store(official))
                missing = [tid for tid in missing if tid not in official]
                if not self.settings.reccobeats:
                    settled.update(missing)
        if self.settings.reccobeats and missing:
            for start in range(0, len(missing), self._batch()):
                chunk = missing[start : start + self._batch()]
                try:
                    fetched = await self._fetch_reccobeats(chunk)
                except RateLimited:
                    raise
                except (ProviderError, TimeoutError) as exc:
                    self._note(f"ReccoBeats failed: {_describe(exc)}")
                    continue
                self._note(None)
                found.update(await self._store(fetched))
                settled.update(tid for tid in chunk if tid not in fetched)
        # TODO: Spotify's web-player data as a third source, for the ids still missing,
        # once the web-player token works again (see the module docs).
        for tid in settled:
            await self._store_miss(tid)
        return found

    async def _official_usable(self) -> bool:
        if not self.settings.official or self._official() is None:
            return False
        return not await self.official_refused()

    async def _fetch_official(self, ids: list[str]) -> dict[str, Features]:
        api = self._official()
        if api is None:
            return {}
        self.fetches += 1
        body = await api.audio_features(ids, timeout=self.settings.timeout_s)
        return parse_official(body, ids)

    async def _fetch_reccobeats(self, ids: list[str]) -> dict[str, Features]:
        self.fetches += 1
        resp = await self._ctx.http.get(
            RECCOBEATS_URL,
            params={"ids": ",".join(ids)},
            headers={"Accept": "application/json"},
            timeout=self.settings.timeout_s,
        )
        if resp.status_code != 200:
            raise _Unavailable(f"ReccoBeats answered HTTP {resp.status_code}")
        try:
            body = resp.json()
        except ValueError:
            raise _Unavailable("ReccoBeats answered garbage") from None
        return parse_reccobeats(body, ids)

    async def _remember_refusal(self) -> None:
        cid = self._client_id()
        if cid is None:
            return
        if not self._official_refused.get(cid):
            self._log.info(
                "spotify: the Web API refuses audio features for this app (HTTP 403); "
                "not asking it again%s",
                ", using ReccoBeats" if self.settings.reccobeats else "",
            )
        self._official_refused[cid] = True
        await self._cache_set(
            OFFICIAL_STATE_PREFIX + cid, {"status": 403}, OFFICIAL_UNAVAILABLE_TTL_S
        )

    # -- memo and cache -------------------------------------------------------------------

    def _remember(self, tid: str, known: Known) -> None:
        self._memo[tid] = known
        self._memo.move_to_end(tid)
        while len(self._memo) > MEMO_SIZE:
            self._memo.popitem(last=False)

    async def _store(self, found: dict[str, Features]) -> dict[str, Features]:
        out: dict[str, Features] = {}
        for tid, features in found.items():
            if features.empty:
                await self._store_miss(tid)
                continue
            self._remember(tid, features)
            await self._cache_set(CACHE_PREFIX + tid, features.dump(), FOUND_TTL_S)
            out[tid] = features
        return out

    async def _store_miss(self, tid: str) -> None:
        self._remember(tid, None)
        await self._cache_set(CACHE_PREFIX + tid, {"miss": True}, MISS_TTL_S)

    async def _read_cache(self, ids: Sequence[str], *, budget_s: float | None) -> None:
        """Move what ``ctx.cache`` knows about ``ids`` into the memo, within ``budget_s``
        (None: no limit). What does not arrive in time stays unknown."""
        if not ids:
            return

        async def read() -> None:
            for tid in ids:
                raw = await self._cache_get(CACHE_PREFIX + tid)
                known = load_cached(raw)
                if known is not False:
                    self._remember(tid, known)

        if budget_s is None:
            await read()
            return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(read(), budget_s)

    async def _cache_get(self, key: str) -> Any:
        try:
            return await self._ctx.cache.get(key)
        except Exception:
            self._log.debug("spotify: cannot read %s from the cache", key, exc_info=True)
            return None

    async def _cache_set(self, key: str, value: Any, ttl_s: float) -> None:
        try:
            await self._ctx.cache.set(key, value, ttl_s=ttl_s)
        except Exception:
            self._log.debug("spotify: cannot store %s in the cache", key, exc_info=True)

    def _note(self, problem: str | None) -> None:
        if problem is not None and problem != self.problem:
            self._log.warning("spotify: audio features: %s", problem)
        elif problem is None and self.problem is not None:
            self._log.info("spotify: audio features recovered")
        self.problem = problem


class _Unavailable(ProviderError):
    pass


def _wanted_id(track: Track) -> str | None:
    return track_id_from_uri(track.key) if wants_features(track) else None


def _describe(exc: BaseException) -> str:
    if isinstance(exc, TimeoutError):
        return "timed out"
    return str(exc).strip() or type(exc).__name__
