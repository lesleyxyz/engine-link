"""The resolver chain GetTrack asks for audio, and the background prepare loop.

Resolvers load from entry points in the ``hub.resolvers`` group (or injected ``factories``)
and run in ``ResolveConfig.order``; unknown ids in the order are logged and skipped, and a
resolver that fails to start, or whose ``[resolvers.<id>]`` section does not validate
against its ``config_model``, is skipped.

- ``resolve(track, budget_s)`` asks each resolver in order, all within ``budget_s`` (about
  1 s), and returns the first hit as ``(resolver_id, source)``. A resolver that raises or
  overruns is logged and skipped. Sources larger than ``MAX_FILE_SIZE`` or with a size of
  0 are rejected. Never downloads anything.
- ``eager(track, budget_s=...)`` does the same with the resolvers that can start a
  progressive fill at GetTrack time (those with an ``eager(track, budget_s)`` method).
- ``reopen(resolver_id, locator)`` rebuilds a source for ``/download``.
- ``enqueue_prepare(track)`` hands the track to the prepare loop: a bounded queue served
  by chain-owned workers, one job per track ref at a time.

The prepare loop (phase 2) resolves the track first, then calls ``prepare()`` on each
resolver in order whose ``handles(track)`` is true, each under ``prepare_timeout_s``, and
resolves again after each call, stopping at the first hit so two resolvers never acquire
the same recording. ``NotAcquirable`` moves on to the next resolver; ``AcquisitionFailed``,
a timeout or an unexpected error is transient. Each run ends in a ``PrepareOutcome``:

- ``resolved``: the chain resolves the track now;
- ``retrying``: something transient failed and attempts remain; the next attempt is due
  ``retry_base_s * 2**(attempts - 1)`` seconds later, or after the longest
  ``retry_after`` a resolver asked for when that is longer (never more than a day);
- ``not_acquirable``: no resolver that applies could help (or none applies);
- ``gave_up``: transient failures used up ``max_attempts``.

Jobs are stored in ``acquisition_jobs`` when a database is given (in memory otherwise), so
backoff and attempts survive restarts. The chain runs no timer of its own: its owner calls
``requeue_due()`` at startup and then periodically (``stats()["next_retry_at"]`` says when
the next retry is due), which queues due retries and the jobs a previous process left
queued or running.

Each resolver gets its own ``ResolverContext``: the hub's ``ResolveConfig`` as ``config``,
its validated ``[resolvers.<id>]`` section as ``settings``, ``<data_dir>/resolvers/<id>`` as
its private directory, the shared thread-pool runner, read access to provider indexes, the
shared audio cache, ``http_factory(id)`` as ``http``, ``secrets.view(namespace)`` as
``secrets`` and ``provider_call`` as ``call_provider``. HTTP clients belong to whoever owns the factory; the chain never closes them.

Download fallbacks. Each track first tries its own service, then the others, in the order
``FALLBACK_ORDER`` gives per provider (docs/download-layer.md has the table): the resolvers
it names are reordered among the places they hold in ``resolve.order``, every other
resolver keeps its place. A resolver whose ``is_fallback(track)`` is true (ytmatch and
beatportdl for a YouTube track) is asked only after an earlier resolver refused the track
for good (``NotAcquirable``: the video is removed, region-locked, age-gated, ...) and none
failed for a passing reason in the same run, so a network error never downloads another
upload instead of the track's own video.

The secrets namespace is the resolver's id unless the resolver declares the optional class
attribute ``secrets_namespace`` (normally a provider id), so a resolver can use the
account a provider already has: the beatportdl resolver declares ``"beatport"`` and reads
``beatport.username`` and ``beatport.password``. A declaration the secrets store rejects
is logged and ignored, never fatal: the resolver then gets its own namespace.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import math
import re
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path
from typing import Any, ClassVar, Literal, get_args

from pydantic import ValidationError

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.clock import Clock
from hub.core.models import Track
from hub.core.text import sanitize
from hub.providers.base import ProviderHttp, SecretsView, SyncRunner, TrackIndexView
from hub.resolve.base import (
    AUDIO_EXTENSIONS,
    MAX_FILE_SIZE,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioSource,
    NotAcquirable,
    Resolver,
    ResolverContext,
    StreamHint,
    served_by,
)
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore

ENTRY_POINT_GROUP = "hub.resolvers"

PrepareStatus = Literal["resolved", "retrying", "gave_up", "not_acquirable"]
JobStatus = Literal["queued", "running", "done", "failed", "gave_up"]  # acquisition_jobs
JOB_STATUSES: tuple[JobStatus, ...] = get_args(JobStatus)

# How each outcome is stored. A permanent "no" ends the job just like running out of
# attempts does; last_error keeps the reasons.
_JOB_STATUS: dict[PrepareStatus, JobStatus] = {
    "resolved": "done",
    "retrying": "failed",
    "gave_up": "gave_up",
    "not_acquirable": "gave_up",
}
_FINISHED: frozenset[str] = frozenset({"done", "gave_up"})
# Resolvers that only serve audio that is already there.
_SERVING_ONLY: frozenset[str] = frozenset({"local", "cache"})
# Per provider: the order its tracks try the acquiring resolvers in, its own service
# first. YouTube: the video itself, another upload of the song, then Beatport (matched by
# artist, title and length). Beatport: beatportdl, then the YouTube match. Spotify (no
# download of its own): Beatport by ISRC, then the YouTube match.
FALLBACK_ORDER: dict[str, tuple[str, ...]] = {
    "youtube": ("ytdlp", "ytmatch", "beatportdl"),
    "beatport": ("beatportdl", "ytmatch"),
    "spotify": ("beatportdl", "ytmatch"),
}

MAX_NOTE_CHARS = 240  # PrepareOutcome.note and acquisition_jobs.last_error
_NOTE_PART_CHARS = 120  # one resolver's share of a note
MAX_RETRY_DELAY_S = 24 * 3600.0  # backoff and retry_after never push a retry further out
# A resolver left with less of the budget than one tick of the loop's clock would only be
# cancelled. asyncio also runs timers up to one tick early (15.6 ms on Windows before
# Python 3.13), so a spent budget can seem to have a few milliseconds left.
_MIN_ASK_S = max(0.001, time.get_clock_info("monotonic").resolution)

# Signed stream URLs carry tokens in their query string.
_URL_QUERY_RE = re.compile(r"(https?://[^\s?#\"'<>]+)[?#][^\s\"'<>]*")

_LOAD_SQL = "SELECT track_ref, status, attempts, next_attempt_at FROM acquisition_jobs"
_STATE_SQL = (
    "INSERT INTO acquisition_jobs (track_ref, status, attempts, next_attempt_at, updated_at)"
    " VALUES (?, ?, ?, ?, ?)"
    " ON CONFLICT (track_ref) DO UPDATE SET status = excluded.status,"
    " attempts = excluded.attempts, next_attempt_at = excluded.next_attempt_at,"
    " updated_at = excluded.updated_at"
)
_OUTCOME_SQL = (
    "INSERT INTO acquisition_jobs"
    " (track_ref, status, attempts, next_attempt_at, last_resolver, last_error, updated_at)"
    " VALUES (?, ?, ?, ?, ?, ?, ?)"
    " ON CONFLICT (track_ref) DO UPDATE SET status = excluded.status,"
    " attempts = excluded.attempts, next_attempt_at = excluded.next_attempt_at,"
    " last_resolver = excluded.last_resolver, last_error = excluded.last_error,"
    " updated_at = excluded.updated_at"
)

_State = Literal["new", "running", "stopped"]

_INVALID: Any = object()  # _settings_for(): the section does not validate


@dataclass(frozen=True)
class PrepareOutcome:
    """What one run of the prepare loop achieved for a track (passed to ``on_outcome``)."""

    track_ref: str
    status: PrepareStatus
    # resolved: the resolver whose prepare() made the track resolvable, or the one serving
    # it when it already was. Otherwise: the resolver the note is mostly about.
    resolver: str | None
    note: str | None  # short and sanitized; None when resolved
    attempts: int  # runs of the loop for this track, this one included
    next_attempt_at: float | None  # epoch seconds (Clock.time()); set only when retrying


@dataclass(slots=True)
class _Job:
    """This process's view of one acquisition_jobs row."""

    ref: str
    status: JobStatus
    attempts: int = 0
    next_attempt_at: float | None = None
    track: Track | None = None  # kept while the job may run again without a lookup


def _invalid_source(source: Any, cap: int) -> str | None:
    """Why ``source`` must not be handed to Engine, or None when it is fine."""
    size = getattr(source, "size", None)
    if not isinstance(size, int) or isinstance(size, bool):
        return f"size is not an integer ({size!r})"
    if size <= 0:
        return "size is 0"
    if size > cap:
        return f"size {size} is above the {cap}-byte per-file limit"
    ext = getattr(source, "ext", None)
    if ext not in AUDIO_EXTENSIONS:
        return f"unknown file extension {ext!r}"
    mime = getattr(source, "mime", None)
    if not isinstance(mime, str) or not mime:
        return "no mime type"
    return None


def _entry_point_factory(ep: EntryPoint) -> Callable[[], Resolver]:
    def create() -> Resolver:
        resolver: Resolver = ep.load()()
        return resolver

    return create


def _clip(text: str, limit: int) -> str:
    text = sanitize(text)
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"


def _brief(exc: BaseException, *, with_type: bool = False) -> str:
    """One short line about ``exc`` for a note: never a traceback, no URL query strings."""
    lines = [line for line in str(exc).splitlines() if line.strip()]
    text = _clip(_URL_QUERY_RE.sub(r"\1?…", lines[0]), _NOTE_PART_CHARS) if lines else ""
    name = type(exc).__name__
    if not text:
        return name
    return f"{name}: {text}" if with_type else text


def _join_notes(parts: list[tuple[str, str]]) -> str:
    return _clip("; ".join(f"{rid}: {text}" for rid, text in parts), MAX_NOTE_CHARS)


def _positive(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value) if math.isfinite(value) and value > 0 else None


def _retry_delay(base_s: float, attempts: int, retry_after: float | None) -> float:
    """``base_s * 2**(attempts - 1)``, or ``retry_after`` when that is longer; capped."""
    delay = max(0.0, base_s) * 2.0 ** min(max(attempts - 1, 0), 40)
    if retry_after is not None and retry_after > delay:
        delay = retry_after
    if not math.isfinite(delay):
        return MAX_RETRY_DELAY_S
    return min(delay, MAX_RETRY_DELAY_S)


def _field_errors(exc: ValidationError) -> str:
    """``field: message`` per error, without the offending values (they may be secrets)."""
    parts: list[str] = []
    for err in exc.errors(include_url=False, include_input=False, include_context=False):
        loc = ".".join(str(part) for part in err.get("loc", ())) or "(section)"
        parts.append(f"{loc}: {err.get('msg', 'invalid')}")
    return "; ".join(parts) or "invalid"


def _being_cancelled() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


class ResolverChain:
    # Tunables; class attributes so the constructor keeps its documented signature.
    start_timeout_s: ClassVar[float] = 20.0
    stop_timeout_s: ClassVar[float] = 5.0
    reopen_timeout_s: ClassVar[float] = 5.0
    prepare_timeout_s: ClassVar[float] = 900.0
    lookup_timeout_s: ClassVar[float] = 10.0  # one track_lookup() in requeue_due()
    callback_timeout_s: ClassVar[float] = 30.0  # one on_outcome() call
    db_timeout_s: ClassVar[float] = 30.0  # one acquisition_jobs read or write

    def __init__(
        self,
        *,
        config: HubConfig,
        clock: Clock,
        log: logging.Logger,
        runner: SyncRunner,
        data_dir: Path,
        background: BackgroundTasks,
        index_for: Callable[[str], TrackIndexView | None],
        factories: Mapping[str, Callable[[], Resolver]] | None = None,
        prepare_workers: int | None = None,
        prepare_queue_size: int = 256,
        db: Database | None = None,
        audio_cache: AudioCacheAPI | None = None,
        secrets: SecretsStore | None = None,
        http_factory: Callable[[str], ProviderHttp] | None = None,
        track_lookup: Callable[[str], Awaitable[Track | None]] | None = None,
        on_outcome: Callable[[Track, PrepareOutcome], Awaitable[None] | None] | None = None,
        provider_call: Callable[..., Awaitable[Any]] | None = None,
        on_metadata: Callable[[str, Track], Awaitable[None] | None] | None = None,
    ) -> None:
        """``prepare_workers`` None: ``resolve.prepare_workers``. ``db``: where jobs are
        kept (None: in memory only). ``track_lookup(ref)`` (normally ``catalog.get``)
        lets ``requeue_due()`` restart jobs stored by an earlier process. ``on_outcome``
        runs after every prepare run; its errors are logged, never raised.
        ``provider_call`` (normally ``ProviderRegistry.call``) is every resolver's
        ``ctx.call_provider``; ``on_metadata`` (normally ``HubCore.on_match_metadata``)
        receives what resolvers report through ``ctx.report_metadata``."""
        self._config = config
        self._clock = clock
        self._log = log
        self._runner = runner
        self._data_dir = data_dir
        # Kept for phase-2 resolvers' follow-up jobs. The chain's own long-lived workers
        # are plain tasks it owns: as spawned background tasks they would occupy
        # concurrency slots forever and keep BackgroundTasks.wait_idle() from returning.
        self._background = background
        self._index_for = index_for
        self._factories = dict(factories) if factories is not None else None
        workers = config.resolve.prepare_workers if prepare_workers is None else prepare_workers
        self._worker_count = max(0, workers)
        self._queue_size = max(1, prepare_queue_size)
        self._db = db
        self._audio_cache = audio_cache
        self._secrets = secrets
        self._http_factory = http_factory
        self._track_lookup = track_lookup
        self._on_outcome = on_outcome
        self._provider_call = provider_call
        self._on_metadata = on_metadata
        self._state: _State = "new"
        self._resolvers: list[tuple[str, Resolver]] = []
        self._queue: asyncio.Queue[Track] | None = None
        self._workers: list[asyncio.Task[None]] = []
        self._pending: set[str] = set()  # refs queued or being prepared
        self._running: set[str] = set()  # refs being prepared right now
        self._jobs: dict[str, _Job] = {}
        self._jobs_loaded = db is None
        self._writes: dict[str, asyncio.Task[None]] = {}  # "queued" rows being written
        self._abandoned: set[asyncio.Task[Any]] = set()  # overrunning resolve() calls
        self._inflight: dict[str, asyncio.Future[PrepareOutcome]] = {}  # runs under way
        self._warned_no_lookup = False

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        if self._state != "new":
            return
        self._state = "running"
        factories = self._discover()
        seen: set[str] = set()
        for rid in self._config.resolve.order:
            if rid in seen:
                self._log.warning("resolver %r listed twice in resolve.order; ignoring", rid)
                continue
            seen.add(rid)
            factory = factories.get(rid)
            if factory is None:
                self._log.warning("unknown resolver %r in resolve.order; skipped", rid)
                continue
            resolver = await self._start_one(rid, factory)
            if resolver is None:
                continue
            if self._state != "running":  # stop() ran while this one was starting
                await self._stop_one(rid, resolver)
                return
            self._resolvers.append((rid, resolver))
        await self._load_jobs()
        if self._state != "running":
            return
        self._queue = asyncio.Queue(maxsize=self._queue_size)
        # Owned, referenced and cancelled in stop(); see __init__ for why not spawn().
        self._workers = [
            asyncio.create_task(self._prepare_worker(), name=f"resolve-prepare-{n}")
            for n in range(self._worker_count)
        ]
        self._log.info("resolvers running: %s", ", ".join(self.ids()) or "none")

    async def stop(self) -> None:
        if self._state == "stopped":
            return
        self._state = "stopped"
        workers, self._workers = self._workers, []
        for task in workers:
            task.cancel()
        abandoned = list(self._abandoned)
        for task in abandoned:
            task.cancel()
        writes = list(self._writes.values())  # "queued" rows: let them land
        pending_tasks = [*workers, *abandoned, *writes]
        if pending_tasks:
            await asyncio.wait(pending_tasks, timeout=self.stop_timeout_s)
        for task in writes:
            task.cancel()
        self._pending.clear()
        self._running.clear()
        resolvers, self._resolvers = self._resolvers, []
        for rid, resolver in reversed(resolvers):
            await self._stop_one(rid, resolver)

    async def _stop_one(self, rid: str, resolver: Resolver) -> None:
        try:
            await asyncio.wait_for(resolver.stop(), timeout=self.stop_timeout_s)
        except Exception:
            self._log.warning("resolver %r failed to stop cleanly", rid, exc_info=True)

    def ids(self) -> list[str]:
        """Running resolvers, in the order they are asked."""
        return [rid for rid, _ in self._resolvers]

    def stats(self) -> dict[str, Any]:
        """For /health: running resolvers, the prepare queue, and acquisition jobs by
        status (including those stored by earlier processes)."""
        counts = Counter(job.status for job in self._jobs.values())
        retries = [
            job.next_attempt_at
            for job in self._jobs.values()
            if job.status == "failed" and job.next_attempt_at is not None
        ]
        return {
            "resolvers": self.ids(),
            "workers": len(self._workers),
            "queue_depth": self._queue.qsize() if self._queue is not None else 0,
            "in_flight": len(self._running),
            "jobs": {status: counts.get(status, 0) for status in JOB_STATUSES},
            "next_retry_at": min(retries, default=None),
        }

    # -- GetTrack ------------------------------------------------------------------------

    async def resolve(self, track: Track, *, budget_s: float) -> tuple[str, AudioSource] | None:
        if not self._resolvers:
            return None
        if budget_s is None:  # tolerated: callers may pass "no budget given"
            budget_s = self._config.eaas.resolve_budget_ms / 1000
        loop = asyncio.get_running_loop()
        # The loop clock, not ctx.clock: the budget must match asyncio's own timeouts.
        deadline = loop.time() + max(0.0, budget_s)
        for rid, resolver in list(self._resolvers):
            remaining = deadline - loop.time()
            if remaining < _MIN_ASK_S:
                self._log.warning(
                    "resolve budget (%.2f s) spent before resolver %r for %s",
                    budget_s,
                    rid,
                    track.ref,
                )
                return None
            source = await self._ask(
                rid, functools.partial(resolver.resolve, track), track, remaining
            )
            if source is not None:
                return rid, source
        return None

    async def eager(self, track: Track, *, budget_s: float) -> tuple[str, AudioSource] | None:
        """GetTrack-time acquisition after a ``resolve()`` miss: ask, in order, each
        resolver that has an ``eager(track, budget_s)`` method and handles ``track``, all
        within ``budget_s``. The first usable source wins; it is checked like a
        ``resolve()`` hit. Failures and overruns are logged and skipped."""
        if not self._resolvers:
            return None
        if budget_s is None:  # tolerated, as in resolve()
            budget_s = self._config.eaas.resolve_budget_ms / 1000
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, budget_s)
        for rid, resolver in list(self._resolvers):
            eager = getattr(resolver, "eager", None)
            if not callable(eager) or self._handles(rid, resolver, track) is not True:
                continue
            remaining = deadline - loop.time()
            if remaining < _MIN_ASK_S:
                self._log.info(
                    "eager budget (%.2f s) spent before resolver %r for %s",
                    budget_s,
                    rid,
                    track.ref,
                )
                return None
            call = functools.partial(eager, track, remaining)
            source = await self._ask(rid, call, track, remaining, what="eager acquisition")
            if source is not None:
                return rid, source
        return None

    async def _ask(
        self,
        rid: str,
        call: Callable[[], Coroutine[Any, Any, AudioSource | None]],
        track: Track,
        timeout: float,
        *,
        what: str = "resolve",
    ) -> AudioSource | None:
        try:
            task: asyncio.Task[AudioSource | None] = asyncio.create_task(call())
        except Exception:
            self._log.warning("resolver %r failed for %s (%s)", rid, track.ref, what, exc_info=True)
            return None
        try:
            done, _ = await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            task.cancel()  # the RPC went away; do not leave the resolver running
            self._abandon(task)
            raise
        if not done:
            task.cancel()
            self._abandon(task)
            self._log.warning(
                "resolver %r overran its %.3f s budget for %s (%s); skipped",
                rid,
                timeout,
                track.ref,
                what,
            )
            return None
        if task.cancelled():
            self._log.warning("resolver %r was cancelled during %s of %s", rid, what, track.ref)
            return None
        exc = task.exception()
        if exc is not None:
            self._log.warning(
                "resolver %r failed for %s (%s): %s", rid, track.ref, what, exc, exc_info=exc
            )
            return None
        source = task.result()
        if source is None:
            return None
        reason = _invalid_source(source, self._size_cap())
        if reason is not None:
            self._log.warning(
                "resolver %r returned an unusable source for %s (%s): %s",
                rid,
                track.ref,
                what,
                reason,
            )
            return None
        return source

    def _abandon(self, task: asyncio.Task[Any]) -> None:
        # Keep a reference until the cancelled task really ends, and consume its outcome
        # so nothing is reported as "never retrieved".
        self._abandoned.add(task)

        def done(t: asyncio.Task[Any]) -> None:
            self._abandoned.discard(t)
            if not t.cancelled() and t.exception() is not None:
                self._log.debug("abandoned resolver call ended with %r", t.exception())

        task.add_done_callback(done)

    def _size_cap(self) -> int:
        return min(MAX_FILE_SIZE, self._config.eaas.max_file_size)

    def _handles(self, rid: str, resolver: Resolver, track: Track) -> bool | None:
        """``resolver.handles(track)``; True without such a method, None when it raised."""
        handles = getattr(resolver, "handles", None)
        if handles is None:
            return True
        try:
            return bool(handles(track))
        except Exception:
            self._log.warning("resolver %r: handles() failed for %s", rid, track.ref, exc_info=True)
            return None

    # -- /download -----------------------------------------------------------------------

    async def reopen(self, resolver_id: str, locator: dict[str, Any]) -> AudioSource | None:
        resolver = next((r for rid, r in self._resolvers if rid == resolver_id), None)
        if resolver is None:
            self._log.warning("reopen: resolver %r is not running", resolver_id)
            return None
        try:
            source = await asyncio.wait_for(resolver.reopen(locator), timeout=self.reopen_timeout_s)
        except TimeoutError:
            self._log.warning("reopen: resolver %r timed out", resolver_id)
            return None
        except Exception:
            self._log.warning("reopen: resolver %r failed", resolver_id, exc_info=True)
            return None
        if source is None:
            return None
        reason = _invalid_source(source, self._size_cap())
        if reason is None:
            promised = locator.get("size") if isinstance(locator, dict) else None
            if isinstance(promised, int) and source.size != promised:
                reason = f"size {source.size} differs from the {promised} bytes promised"
        if reason is not None:
            self._log.warning("reopen: resolver %r: %s", resolver_id, reason)
            return None
        return source

    # -- background preparation: queueing -----------------------------------------------

    def enqueue_prepare(self, track: Track) -> bool:
        """Hand ``track`` to the prepare loop. True when it is now queued, already queued
        or being prepared, or waiting for a scheduled retry (backoff and ``retry_after``
        hold; ``requeue_due()`` starts it when due). False when the queue is full or the
        chain is not running (the track stays Wanted).

        A finished job (resolved, gave up, not acquirable) starts over with fresh
        attempts: its audio may be gone, or a resolver may be able to help now."""
        if not self._accepting():
            return False
        ref = track.ref
        if ref in self._pending:
            return True
        job = self._jobs.get(ref)
        if job is not None and job.status == "failed" and not self._is_due(job):
            job.track = track  # the scheduled retry uses the newest metadata
            return True
        return self._enqueue(track, fresh=job is None or job.status in _FINISHED)

    async def requeue_due(self) -> int:
        """Queue every failed job whose ``next_attempt_at`` has passed and every job an
        earlier process left queued or running (back to queued), keeping their attempts.

        Tracks come from memory or ``track_lookup``; a job whose track the lookup no
        longer knows is given up. Returns how many jobs were queued."""
        if not self._accepting():
            return 0
        await self._load_jobs()
        due = sorted(
            (
                job
                for job in self._jobs.values()
                if job.ref not in self._pending and self._is_due(job)
            ),
            # Interrupted jobs first, then retries in the order they fell due.
            key=lambda job: (job.status == "failed", job.next_attempt_at or 0.0, job.ref),
        )
        queued = 0
        for job in due:
            if self._queue is None or self._queue.full():
                break  # the rest stay due for the next call
            track = job.track if job.track is not None else await self._lookup(job)
            if track is None:
                continue
            if not self._accepting():
                break
            if job.ref in self._pending or not self._is_due(job):
                continue  # queued or finished while the track was looked up
            if not self._enqueue(track, fresh=False):
                break  # filled up while the track was looked up
            queued += 1
        return queued

    async def drain(self, timeout: float | None = None) -> None:
        """Wait until every queued prepare job has finished (tests, graceful shutdown)."""
        if self._queue is not None and self._workers:
            await asyncio.wait_for(self._queue.join(), timeout)

    def _accepting(self) -> bool:
        return self._state == "running" and self._queue is not None and bool(self._workers)

    def _is_due(self, job: _Job) -> bool:
        """Queued or running but not in this process's queue (an earlier process's), or
        failed with its retry due."""
        if job.status in ("queued", "running"):
            return job.ref not in self._pending
        if job.status != "failed":
            return False
        return job.next_attempt_at is None or job.next_attempt_at <= self._clock.time()

    def _enqueue(self, track: Track, *, fresh: bool) -> bool:
        queue = self._queue
        assert queue is not None
        ref = track.ref
        try:
            queue.put_nowait(track)
        except asyncio.QueueFull:
            self._log.warning("prepare queue full; %s stays Wanted", ref)
            return False
        self._pending.add(ref)
        job = self._jobs.get(ref)
        if job is None:
            job = self._jobs[ref] = _Job(ref, "queued")
        if fresh:
            job.attempts = 0
        job.status = "queued"
        job.next_attempt_at = None
        job.track = track
        if self._db is not None:
            # The worker waits for this write before it stores "running", so the rows of
            # one job never land out of order.
            previous = self._writes.get(ref)
            write = asyncio.create_task(
                self._write_after(previous, _STATE_SQL, self._state_row(job)),
                name=f"resolve-job-{ref}",
            )
            self._writes[ref] = write
            write.add_done_callback(functools.partial(self._forget_write, ref))
        return True

    async def _lookup(self, job: _Job) -> Track | None:
        lookup = self._track_lookup
        if lookup is None:
            if not self._warned_no_lookup:
                self._warned_no_lookup = True
                self._log.warning("stored prepare jobs cannot be restarted without track_lookup")
            return None
        try:
            track = await asyncio.wait_for(lookup(job.ref), timeout=self.lookup_timeout_s)
        except Exception:
            self._log.warning(
                "could not look up %s to restart its prepare job", job.ref, exc_info=True
            )
            return None
        if track is None:
            # Nothing describes the track any more, so nothing can acquire it. (Unless it
            # was queued again while it was looked up: then that request knew the track.)
            if self._is_due(job):
                self._log.warning("%s is no longer known; its prepare job is given up", job.ref)
                job.status = "gave_up"
                job.next_attempt_at = None
                job.track = None
                note = "the track is no longer known"
                await self._write(
                    _OUTCOME_SQL,
                    (job.ref, job.status, job.attempts, None, None, note, self._clock.time()),
                )
            return None
        if track.ref != job.ref:
            self._log.warning("track_lookup(%r) returned %r; not restarting it", job.ref, track.ref)
            return None
        return track

    # -- background preparation: the loop ------------------------------------------------

    async def _prepare_worker(self) -> None:
        queue = self._queue
        assert queue is not None
        while True:
            track = await queue.get()
            try:
                await self._run_once(track)
            except Exception:
                self._log.exception("prepare failed for %s", track.ref)
            finally:
                self._pending.discard(track.ref)
                queue.task_done()

    async def _run_once(self, track: Track) -> PrepareOutcome:
        """Run the job for ``track``, or wait for the run already under way (a worker's or
        ``acquire_now()``'s) and share its outcome: one acquisition per track at a time."""
        ref = track.ref
        running = self._inflight.get(ref)
        if running is not None:
            return await asyncio.shield(running)
        future: asyncio.Future[PrepareOutcome] = asyncio.get_running_loop().create_future()
        self._inflight[ref] = future
        try:
            outcome = await self._run_job(track)
        except BaseException as exc:
            if isinstance(exc, Exception):
                future.set_exception(exc)
                future.exception()  # retrieved: waiters re-raise it, nobody else must
            else:
                future.cancel()
            raise
        else:
            future.set_result(outcome)
            return outcome
        finally:
            self._running.discard(ref)
            if self._inflight.get(ref) is future:
                del self._inflight[ref]

    def order_for(self, track: Track) -> list[tuple[str, Resolver]]:
        """The running resolvers in the order ``track`` tries them: ``resolve.order``, with
        the ones ``FALLBACK_ORDER`` names for its provider put in that order among the
        places they hold."""
        resolvers = list(self._resolvers)
        wanted = FALLBACK_ORDER.get(track.provider)
        if not wanted:
            return resolvers
        slots = [i for i, (rid, _) in enumerate(resolvers) if rid in wanted]
        listed = sorted((resolvers[i] for i in slots), key=lambda item: wanted.index(item[0]))
        for i, item in zip(slots, listed, strict=True):
            resolvers[i] = item
        return resolvers

    def _is_fallback(self, rid: str, resolver: Resolver, track: Track) -> bool:
        check = getattr(resolver, "is_fallback", None)
        if not callable(check):
            return False
        try:
            return bool(check(track))
        except Exception:
            self._log.warning("resolver %r: is_fallback() failed for %s", rid, track.ref)
            return False

    def stream_hint(self, track: Track) -> StreamHint | None:
        """What the first resolver that would acquire ``track`` (not a fallback) says it
        delivers; None when it does not know or nothing acquires the track."""
        for rid, resolver in self.order_for(track):
            if rid in _SERVING_ONLY or self._handles(rid, resolver, track) is not True:
                continue
            if self._is_fallback(rid, resolver, track):
                continue
            hint = getattr(resolver, "stream_hint", None)
            if not callable(hint):
                return None
            try:
                value = hint(track)
            except Exception:
                self._log.warning("resolver %r: stream_hint() failed for %s", rid, track.ref)
                return None
            return value if isinstance(value, StreamHint) else None
        return None

    def can_acquire(self, track: Track) -> bool:
        """Whether a resolver that acquires audio (anything but ``local`` and ``cache``)
        handles ``track``."""
        return any(
            rid not in _SERVING_ONLY and self._handles(rid, resolver, track) is True
            for rid, resolver in self._resolvers
        )

    async def acquire_now(self, track: Track) -> PrepareOutcome | None:
        """Run the prepare job for ``track`` now, in the caller's task, instead of waiting
        for a worker (stream-on-load: a player is waiting). A job already running for it is
        joined, never started twice; a queued one is run now and the worker that later
        takes it finds it resolved. A finished job starts over with fresh attempts. None
        when the chain is not running."""
        if self._state != "running":
            return None
        ref = track.ref
        if ref not in self._inflight:
            job = self._jobs.get(ref)
            if job is None:
                job = self._jobs[ref] = _Job(ref, "queued")
            elif job.status in _FINISHED:
                job.attempts = 0
        return await self._run_once(track)

    async def _run_job(self, track: Track) -> PrepareOutcome:
        ref = track.ref
        write = self._writes.get(ref)
        if write is not None:
            await asyncio.wait({write})  # its "queued" row lands before "running"
        job = self._jobs.get(ref)
        if job is None:  # defensive: _enqueue() always creates one
            job = self._jobs[ref] = _Job(ref, "queued")
        job.status = "running"
        job.attempts += 1
        job.track = track
        self._running.add(ref)
        # Counted before it runs: a job that crashes the process still uses an attempt.
        await self._write(_STATE_SQL, self._state_row(job))
        outcome = await self._prepare(track, job.attempts)
        job.status = _JOB_STATUS[outcome.status]
        job.next_attempt_at = outcome.next_attempt_at
        if outcome.status != "retrying":
            job.track = None
        await self._write(
            _OUTCOME_SQL,
            (
                ref,
                job.status,
                outcome.attempts,
                outcome.next_attempt_at,
                outcome.resolver,
                outcome.note,
                self._clock.time(),
            ),
        )
        self._report(outcome)
        await self._notify(track, outcome)
        return outcome

    async def _prepare(self, track: Track, attempts: int) -> PrepareOutcome:
        """Resolve ``track``; else ask each resolver that handles it to prepare it, in
        order, stopping as soon as the chain can resolve it, so two resolvers never
        acquire the same recording."""
        ref = track.ref
        budget = self._config.eaas.resolve_budget_ms / 1000
        hit = await self.resolve(track, budget_s=budget)
        if hit is not None:
            self._log.debug("%s is resolvable; prepare done", ref)
            return PrepareOutcome(ref, "resolved", served_by(*hit), None, attempts, None)
        notes: list[tuple[str, str]] = []
        failed_by: str | None = None  # the last resolver with a transient failure
        refused_by: str | None = None  # the last resolver that said NotAcquirable
        retry_after: float | None = None
        idle: list[str] = []  # prepared without complaint, yet still not resolvable
        for rid, resolver in self.order_for(track):
            applies = self._handles(rid, resolver, track)
            if applies is False:
                continue
            if applies is None:  # unknown whether it could help: worth another attempt
                failed_by = rid
                notes.append((rid, "handles() failed"))
                continue
            if self._is_fallback(rid, resolver, track) and (
                failed_by is not None or refused_by is None
            ):
                # Only after the track's own service said no for good, never instead of a
                # retry of it.
                self._log.debug("resolver %r: not a fallback for %s yet", rid, ref)
                continue
            prepared = False
            try:
                await asyncio.wait_for(resolver.prepare(track), timeout=self.prepare_timeout_s)
            except NotAcquirable as exc:
                refused_by = rid
                notes.append((rid, _brief(exc)))
                self._log.info("resolver %r cannot acquire %s: %s", rid, ref, notes[-1][1])
            except AcquisitionFailed as exc:
                failed_by = rid
                notes.append((rid, _brief(exc)))
                wait = _positive(exc.retry_after)
                if wait is not None and (retry_after is None or wait > retry_after):
                    retry_after = wait
                self._log.warning("resolver %r: prepare of %s failed: %s", rid, ref, notes[-1][1])
            except TimeoutError:
                failed_by = rid
                notes.append((rid, "timed out"))
                self._log.warning("resolver %r: prepare of %s timed out", rid, ref)
            except asyncio.CancelledError:
                if _being_cancelled():
                    raise
                failed_by = rid  # the resolver's own work was cancelled, not this job
                notes.append((rid, "cancelled"))
                self._log.warning("resolver %r: prepare of %s was cancelled", rid, ref)
            except Exception as exc:
                failed_by = rid
                notes.append((rid, _brief(exc, with_type=True)))
                self._log.warning("resolver %r: prepare of %s failed", rid, ref, exc_info=True)
            else:
                prepared = True
                idle.append(rid)
            hit = await self.resolve(track, budget_s=budget)
            if hit is not None:
                resolver_id = rid if prepared else served_by(*hit)
                return PrepareOutcome(ref, "resolved", resolver_id, None, attempts, None)
        if notes:
            note = _join_notes(notes)
        elif idle:
            note = _clip(f"no resolver acquired it (tried {', '.join(idle)})", MAX_NOTE_CHARS)
        else:
            note = "no resolver handles this track"
        if failed_by is None:
            return PrepareOutcome(ref, "not_acquirable", refused_by, note, attempts, None)
        if attempts < max(1, self._config.resolve.max_attempts):
            delay = _retry_delay(self._config.resolve.retry_base_s, attempts, retry_after)
            next_at = self._clock.time() + delay
            return PrepareOutcome(ref, "retrying", failed_by, note, attempts, next_at)
        return PrepareOutcome(ref, "gave_up", failed_by, note, attempts, None)

    def _report(self, outcome: PrepareOutcome) -> None:
        ref, note = outcome.track_ref, outcome.note
        if outcome.status == "resolved":
            self._log.info("prepared %s (%s)", ref, outcome.resolver)
        elif outcome.status == "retrying":
            delay = (outcome.next_attempt_at or 0.0) - self._clock.time()
            self._log.info(
                "prepare of %s failed (attempt %d of %d); retrying in %.0f s: %s",
                ref,
                outcome.attempts,
                max(1, self._config.resolve.max_attempts),
                delay,
                note,
            )
        elif outcome.status == "gave_up":
            self._log.warning("gave up on %s after %d attempts: %s", ref, outcome.attempts, note)
        else:
            self._log.info("%s cannot be acquired: %s", ref, note)

    async def _notify(self, track: Track, outcome: PrepareOutcome) -> None:
        callback = self._on_outcome
        if callback is None:
            return
        try:
            result = callback(track, outcome)
            if inspect.isawaitable(result):
                await asyncio.wait_for(result, timeout=self.callback_timeout_s)
        except TimeoutError:
            self._log.warning("on_outcome for %s timed out", outcome.track_ref)
        except Exception:
            self._log.exception("on_outcome failed for %s", outcome.track_ref)

    # -- background preparation: acquisition_jobs ----------------------------------------

    async def _load_jobs(self) -> None:
        """Read acquisition_jobs once, so retries keep their backoff and attempts across
        restarts. On failure the chain runs on; the next requeue_due() tries again."""
        db = self._db
        if db is None or self._jobs_loaded:
            return
        try:
            rows = await asyncio.wait_for(db.fetchall(_LOAD_SQL), timeout=self.db_timeout_s)
        except Exception:
            self._log.warning("could not read the stored prepare jobs", exc_info=True)
            return
        statuses: frozenset[str] = frozenset(JOB_STATUSES)
        for row in rows:
            ref, status = row["track_ref"], row["status"]
            if not isinstance(ref, str) or status not in statuses or ref in self._jobs:
                continue  # a job this process already touched knows better
            attempts = row["attempts"] if isinstance(row["attempts"], int) else 0
            next_at = row["next_attempt_at"]
            self._jobs[ref] = _Job(
                ref,
                status,
                max(0, attempts),
                float(next_at) if isinstance(next_at, int | float) else None,
            )
        self._jobs_loaded = True

    def _state_row(self, job: _Job) -> tuple[Any, ...]:
        return (job.ref, job.status, job.attempts, job.next_attempt_at, self._clock.time())

    async def _write_after(
        self, previous: asyncio.Task[None] | None, sql: str, params: tuple[Any, ...]
    ) -> None:
        if previous is not None and not previous.done():
            await asyncio.wait({previous})
        await self._write(sql, params)

    async def _write(self, sql: str, params: tuple[Any, ...]) -> None:
        """One acquisition_jobs write. Failures are logged: the job itself goes on."""
        db = self._db
        if db is None:
            return
        try:
            await asyncio.wait_for(db.execute(sql, params), timeout=self.db_timeout_s)
        except Exception:
            self._log.warning("could not store the prepare job for %s", params[0], exc_info=True)

    def _forget_write(self, ref: str, task: asyncio.Task[None]) -> None:
        if self._writes.get(ref) is task:
            del self._writes[ref]

    # -- loading -------------------------------------------------------------------------

    def _discover(self) -> Mapping[str, Callable[[], Resolver]]:
        if self._factories is not None:
            return self._factories
        found: dict[str, Callable[[], Resolver]] = {}
        try:
            eps = entry_points(group=ENTRY_POINT_GROUP)
        except Exception:
            self._log.exception("could not read %s entry points", ENTRY_POINT_GROUP)
            return found
        for ep in eps:
            if ep.name in found:
                self._log.warning("duplicate resolver entry point %r; keeping the first", ep.name)
                continue
            found[ep.name] = _entry_point_factory(ep)
        return found

    async def _report_metadata(self, track_ref: str, match: Track) -> None:
        """``ctx.report_metadata``: hand a match to ``on_metadata``; never raises."""
        callback = self._on_metadata
        if callback is None:
            return
        try:
            result = callback(track_ref, match)
            if inspect.isawaitable(result):
                await asyncio.wait_for(result, self.callback_timeout_s)
        except Exception:
            self._log.exception("on_metadata failed for %s", track_ref)

    async def _start_one(self, rid: str, factory: Callable[[], Resolver]) -> Resolver | None:
        try:
            resolver = factory()
        except Exception:
            self._log.exception("resolver %r could not be loaded; skipped", rid)
            return None
        declared = getattr(resolver, "id", rid)
        if declared != rid:
            self._log.warning("resolver %r declares id %r; using %r", rid, declared, rid)
        settings = self._settings_for(rid, resolver)
        if settings is _INVALID:
            return None
        ctx = ResolverContext(
            resolver_id=rid,
            config=self._config.resolve,
            log=self._log.getChild(rid),
            clock=self._clock,
            data_dir=self._data_dir / "resolvers" / rid,
            run_sync=self._runner,
            index_for=self._index_for,
            settings=settings,
            audio_cache=self._audio_cache,
            http=self._http_for(rid),
            secrets=self._secrets_for(rid, resolver),
            call_provider=self._provider_call,
            report_metadata=self._report_metadata if self._on_metadata is not None else None,
        )
        try:
            await asyncio.to_thread(ctx.data_dir.mkdir, parents=True, exist_ok=True)
            await asyncio.wait_for(resolver.start(ctx), timeout=self.start_timeout_s)
        except TimeoutError:
            self._log.error(
                "resolver %r did not start within %.0f s; skipped", rid, self.start_timeout_s
            )
            return None
        except Exception:
            self._log.exception("resolver %r failed to start; skipped", rid)
            return None
        return resolver

    def _settings_for(self, rid: str, resolver: Resolver) -> Any:
        """``[resolvers.<rid>]`` validated by the resolver's ``config_model``; None when it
        has none; ``_INVALID`` (logged, the resolver is skipped) when it does not
        validate."""
        section = self._config.resolver_section(rid)
        model = getattr(resolver, "config_model", None)
        if model is None:
            if section:
                self._log.warning("[resolvers.%s] ignored: resolver %r takes no settings", rid, rid)
            return None
        try:
            return model.model_validate(section)
        except ValidationError as exc:
            self._log.error(
                "resolver %r skipped: invalid [resolvers.%s]: %s", rid, rid, _field_errors(exc)
            )
        except Exception:
            self._log.exception("resolver %r skipped: cannot validate [resolvers.%s]", rid, rid)
        return _INVALID

    def _http_for(self, rid: str) -> ProviderHttp | None:
        if self._http_factory is None:
            return None
        try:
            return self._http_factory(rid)
        except Exception:
            self._log.exception("resolver %r: no HTTP client (the factory failed)", rid)
            return None

    def _secrets_for(self, rid: str, resolver: Resolver) -> SecretsView | None:
        """``secrets.view()`` of the resolver's optional ``secrets_namespace`` class
        attribute, else of its id. A declaration the store rejects costs the resolver the
        shared namespace, not its secrets view."""
        store = self._secrets
        if store is None:
            return None
        # Never raises: _start_one() builds the context outside its error handling.
        try:
            # Through the instance: the class attribute, or an instance's own value.
            namespace = getattr(resolver, "secrets_namespace", None)
            if namespace is not None and namespace != rid:
                return store.view(namespace)
        except Exception as exc:
            self._log.warning(
                "resolver %r: unusable secrets_namespace (%s: %s); it reads its own secrets",
                rid,
                type(exc).__name__,
                exc,
            )
        try:
            return store.view(rid)
        except Exception:
            self._log.exception("resolver %r: no secrets view", rid)
            return None
