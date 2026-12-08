"""Downloads: ``hub get``, whole lists fetched into the hub's audio cache.

A link (a Beatport chart, release, track or playlist; a Spotify playlist, album or track;
a YouTube playlist or video) is read by the running provider that claims it
(``LinkProvider``: ``parse_url`` and ``list_from_url``), through the registry, so its
timeouts, rate limit and circuit breaker apply. Its tracks are then acquired through the
normal acquisition chain (``ResolverChain``): each track's own service first, then its
fallbacks (beatportdl, Beatport by ISRC, ytdlp, ytmatch, ...). Nothing here downloads by
itself, and the files land where every acquisition does (``<data_dir>/audio/<source>/``).

Lists
    Without a name each link is one list, keyed by what it names
    (``"beatport:chart:906807"``) and named after the source's title; getting the link
    again refreshes the list: the source's current tracks in its order, tracks already
    done keep their state. With a name (``--name``) every link goes into the list shown
    under that name (keyed ``"name:<name>"`` when it is new), appending tracks it does not
    hold yet. Names are unique (case-insensitively); a clash gets " (2)".

    Lists and their items live in ``download_lists`` and ``download_items``; a list with
    pending items is picked up again when the hub starts, so a restart continues it.

Per track
    A resolver that already has its audio (``local``, ``cache``): "had". Else the chain's
    prepare job runs now (``acquire_now``, one job per track at a time, persisted in
    ``acquisition_jobs``): resolved is "downloaded"; anything else is "failed" with the
    chain's note, and the track goes on Wanted (``failed``, or ``preparing`` while the
    chain retries it with backoff), where retries go on as usual. A retry that resolves
    later marks the item downloaded (``note_resolved``). At most ``[downloads] workers``
    tracks (default ``[resolve] prepare_workers``) are acquired at once, over every list.

On the player
    The Downloads folder holds one playlist per list (``hub/downloads/<id>``, stable wire
    ids from ``IdRegistry``), newest first, with all of the list's tracks in source order,
    whether their audio is there yet or not. A new or removed list reshapes the tree (one
    hierarchy change, from the core's snapshot); a track that becomes ready refreshes its
    list through the core's debounced content changes.

Progress
    Each finished track is a numbered ``DownloadEvent`` kept in memory, which ``hub get``
    follows (``progress``) in-process or through the bridge's admin endpoints.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import sqlite3
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, Literal

from pydantic import BaseModel, Field

from hub.config import HubConfig
from hub.core.catalog import Catalog
from hub.core.clock import Clock
from hub.core.ids import IdRegistry
from hub.core.models import SourceList, Track
from hub.core.registry import ProviderRegistry
from hub.core.text import sanitize
from hub.core.tree import DownloadsEntry, download_list_ref
from hub.core.wanted import WantedList
from hub.providers.base import (
    AuthExpired,
    LinkProvider,
    NotFound,
    ProviderError,
    RateLimited,
)
from hub.resolve.base import served_by
from hub.storage.db import Database

ItemStatus = Literal["pending", "downloaded", "had", "failed"]

_MAX_NOTE_CHARS = 240
_MAX_NAME_CHARS = 120

_LIST_SQL = (
    "SELECT l.id, l.list_key, l.name, l.title, l.sources, l.created_at,"
    " count(i.position) AS total,"
    " coalesce(sum(i.status = 'pending'), 0) AS pending,"
    " coalesce(sum(i.status = 'downloaded'), 0) AS downloaded,"
    " coalesce(sum(i.status = 'had'), 0) AS had,"
    " coalesce(sum(i.status = 'failed'), 0) AS failed"
    " FROM download_lists l LEFT JOIN download_items i ON i.list_id = l.id"
)


class UnusableLink(Exception):
    """A link no running provider takes, or one its provider could not read."""


class DownloadList(BaseModel):
    """One ``hub get`` list and where its tracks stand."""

    id: int
    name: str  # the playlist's title on the player
    title: str  # the source's own title
    sources: list[str] = Field(default_factory=list)
    created_at: float
    total: int = 0
    pending: int = 0
    downloaded: int = 0
    had: int = 0
    failed: int = 0
    running: bool = False  # tracks of it are being acquired right now

    @property
    def ref(self) -> str:
        return download_list_ref(self.id)


class DownloadEvent(BaseModel):
    """One track of a list that finished (or, ``downloaded`` later, a retry that did)."""

    seq: int
    list_id: int
    position: int  # 1-based, in the list
    total: int
    ref: str
    label: str  # "Artist - Title (Mix)"
    status: ItemStatus
    resolver: str | None = None
    note: str | None = None


class PreviewTrack(BaseModel):
    ref: str
    label: str
    have: str | None = None  # the resolver that already has its audio


class LinkPreview(BaseModel):
    """``--dry-run``: what a link holds and what of it is already there."""

    url: str
    provider: str
    kind: str
    title: str
    tracks: list[PreviewTrack] = Field(default_factory=list)


class LinkFailure(BaseModel):
    url: str
    error: str


class GetResult(BaseModel):
    lists: list[DownloadList] = Field(default_factory=list)
    previews: list[LinkPreview] = Field(default_factory=list)
    errors: list[LinkFailure] = Field(default_factory=list)
    seq: int = 0  # the progress events before this request: follow from here


class Progress(BaseModel):
    download: DownloadList
    events: list[DownloadEvent] = Field(default_factory=list)
    seq: int = 0  # pass it as ``since`` next time


@dataclass(frozen=True)
class _Done:
    status: ItemStatus
    resolver: str | None = None
    note: str | None = None
    retrying: bool = False


def track_label(track: Track) -> str:
    """``"Artist, Artist - Title (Mix)"``."""
    title = track.title
    if track.mix and track.mix.casefold() not in title.casefold():
        title = f"{title} ({track.mix})"
    return f"{', '.join(track.artists)} - {title}" if track.artists else title


def _dedupe(tracks: Iterable[Track]) -> list[Track]:
    seen: set[str] = set()
    out: list[Track] = []
    for track in tracks:
        if track.ref not in seen:
            seen.add(track.ref)
            out.append(track)
    return out


def _sources(raw: object) -> list[str]:
    try:
        value = json.loads(raw) if isinstance(raw, str) else []
    except ValueError:
        return []
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _row_list(row: sqlite3.Row, running: bool) -> DownloadList:
    return DownloadList(
        id=row["id"],
        name=row["name"],
        title=row["title"],
        sources=_sources(row["sources"]),
        created_at=row["created_at"],
        total=row["total"] or 0,
        pending=row["pending"] or 0,
        downloaded=row["downloaded"] or 0,
        had=row["had"] or 0,
        failed=row["failed"] or 0,
        running=running,
    )


def _describe(exc: BaseException) -> str:
    text = " ".join(str(exc).split())[:_MAX_NOTE_CHARS]
    if isinstance(exc, TimeoutError):
        return "timed out"
    if isinstance(exc, AuthExpired):
        return f"not logged in or refused ({text or 'auth expired'})"
    if isinstance(exc, RateLimited):
        return f"rate limited ({text})" if text else "rate limited"
    return text or type(exc).__name__


class DownloadManager:
    """``hub get`` lists: reading links, persisting lists, acquiring their tracks."""

    max_events: ClassVar[int] = 5000  # progress events kept in memory, over every list

    def __init__(
        self,
        *,
        config: HubConfig,
        db: Database,
        ids: IdRegistry,
        catalog: Catalog,
        registry: ProviderRegistry | None,
        resolvers: Any,
        wanted: WantedList,
        clock: Clock,
        log: logging.Logger,
        on_tree_changed: Callable[[], None] | None = None,
        on_list_changed: Callable[[str], None] | None = None,
        on_wanted_changed: Callable[[], None] | None = None,
        on_source: Callable[[Track, str], Awaitable[None]] | None = None,
    ) -> None:
        """``resolvers``: the ``ResolverChain`` (``resolve``, ``acquire_now``). Listing
        and removing lists needs neither it nor ``registry`` (None: ``hub get --list`` on
        a hub that is not running). The callbacks: the tree's shape changed (a list came or went), a list's rows changed
        (a track became ready; debounced by the caller), Wanted changed; ``on_source``: a
        track turned out to be playable already, from that source (an owned file)."""
        self._config = config
        self._db = db
        self._ids = ids
        self._catalog = catalog
        self._registry = registry
        self._resolvers = resolvers
        self._wanted = wanted
        self._clock = clock
        self._log = log
        self._on_tree_changed = on_tree_changed
        self._on_list_changed = on_list_changed
        self._on_wanted_changed = on_wanted_changed
        self._on_source = on_source
        self._state: Literal["new", "running", "stopped"] = "new"
        self._slots = asyncio.Semaphore(self.workers)
        self._runners: dict[int, asyncio.Task[None]] = {}
        self._rerun: set[int] = set()  # lists that got new pending items while running
        self._lock = asyncio.Lock()  # list rows: submit, remove
        self._events: deque[DownloadEvent] = deque(maxlen=self.max_events)
        self._seq = 0
        self._wake = asyncio.Event()

    @property
    def workers(self) -> int:
        cfg = self._config
        return max(1, cfg.downloads.workers or cfg.resolve.prepare_workers or 1)

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        """Pick up the lists a previous run left with pending tracks."""
        if self._state != "new":
            return
        self._state = "running"
        rows = await self._db.fetchall(
            "SELECT DISTINCT list_id FROM download_items WHERE status = 'pending' ORDER BY list_id"
        )
        for row in rows:
            self._log.info("downloads: continuing list %d", row["list_id"])
            self._start_runner(row["list_id"])

    async def stop(self) -> None:
        if self._state == "stopped":
            return
        self._state = "stopped"
        tasks = [t for t in self._runners.values() if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=5.0)
        self._notify_waiters()

    # -- reading links -------------------------------------------------------------------

    async def read_link(self, url: str) -> SourceList:
        """The tracks behind ``url``, from the running provider that claims it (each
        track once, at most ``[downloads] max_tracks``). Raises ``UnusableLink``."""
        url = url.strip()
        registry = self._registry
        if registry is None:
            raise UnusableLink("no providers are running")
        for pid in registry.ids():
            provider = registry.get(pid)
            if not isinstance(provider, LinkProvider):
                continue
            try:
                claimed = provider.parse_url(url) is not None
            except Exception:
                self._log.warning("provider %r: parse_url failed", pid, exc_info=True)
                continue
            if not claimed:
                continue
            title = registry.title(pid)
            try:
                source = await registry.call(
                    pid,
                    "list_url",
                    functools.partial(_read_link, url=url),
                    timeout_s=self._config.downloads.list_timeout_s,
                )
            except NotFound as exc:
                raise UnusableLink(f"{title}: {_describe(exc)}") from None
            except (ProviderError, TimeoutError) as exc:
                raise UnusableLink(f"{title}: {_describe(exc)}") from None
            if not isinstance(source, SourceList):
                raise UnusableLink(f"{title}: unreadable answer")
            tracks = _dedupe(t for t in source.tracks if t.provider == pid)
            limit = self._config.downloads.max_tracks
            if len(tracks) > limit:
                self._log.warning("%s: %d tracks; taking the first %d", url, len(tracks), limit)
            return source.model_copy(
                update={
                    "provider": pid,
                    "title": sanitize(source.title, max_len=_MAX_NAME_CHARS) or source.key,
                    "tracks": tracks[:limit],
                }
            )
        raise UnusableLink(
            "no running provider takes this link (Beatport, Spotify and YouTube links work)"
        )

    async def get(
        self, urls: Sequence[str], *, name: str | None = None, dry_run: bool = False
    ) -> GetResult:
        """``hub get``: read every link; with ``dry_run`` only say what each holds and
        what of it is there already, else submit them (one list per link, or all into the
        list called ``name``). A link that cannot be read is reported, never fatal."""
        result = GetResult(seq=self._seq)
        sources: list[SourceList] = []
        for url in dict.fromkeys(u.strip() for u in urls if u and u.strip()):
            try:
                sources.append(await self.read_link(url))
            except UnusableLink as exc:
                result.errors.append(LinkFailure(url=url, error=str(exc)))
        if dry_run:
            result.previews = [await self.preview(source) for source in sources]
            return result
        wanted_name = sanitize(name, max_len=_MAX_NAME_CHARS) if name else ""
        if not sources:
            return result
        if wanted_name:
            result.lists.append(await self.submit(sources, name=wanted_name))
        else:
            for source in sources:
                result.lists.append(await self.submit([source]))
        return result

    async def preview(self, source: SourceList) -> LinkPreview:
        """``--dry-run``: the link's tracks and which resolver already has each one."""
        budget = self._config.eaas.resolve_budget_ms / 1000
        tracks: list[PreviewTrack] = []
        for track in source.tracks:
            hit = None
            with contextlib.suppress(Exception):
                hit = await self._resolvers.resolve(track, budget_s=budget)
            tracks.append(
                PreviewTrack(
                    ref=track.ref,
                    label=track_label(track),
                    have=hit[0] if hit is not None else None,
                )
            )
        return LinkPreview(
            url=source.url,
            provider=source.provider,
            kind=source.kind,
            title=source.title,
            tracks=tracks,
        )

    # -- lists ---------------------------------------------------------------------------

    async def submit(
        self, sources: Sequence[SourceList], *, name: str | None = None
    ) -> DownloadList:
        """Store the list for ``sources`` (see the module docs for names and keys) and
        start acquiring its pending tracks."""
        if not sources:
            raise ValueError("nothing to submit")
        tracks = _dedupe(t for source in sources for t in source.tracks)
        links = [source.url for source in sources]
        title = sources[0].title if len(sources) == 1 else (name or sources[0].title)
        now = self._clock.time()
        async with self._lock:
            row = None
            if name:
                row = await self._db.fetchone(
                    "SELECT id, list_key, name, sources FROM download_lists"
                    " WHERE name = ? COLLATE NOCASE",
                    (name,),
                )
                key = row["list_key"] if row is not None else f"name:{name.casefold()}"
            else:
                key = f"{sources[0].provider}:{sources[0].key}"
                row = await self._db.fetchone(
                    "SELECT id, list_key, name, sources FROM download_lists WHERE list_key = ?",
                    (key,),
                )
            if row is None:
                display = await self._unique_name(name or title)
                result = await self._db.execute(
                    "INSERT INTO download_lists"
                    " (list_key, name, title, sources, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (key, display, title, json.dumps(links), now, now),
                )
                list_id = result.lastrowid
                assert list_id is not None
                await self._write_items(list_id, [t.ref for t in tracks], {}, now)
                self._log.info(
                    "downloads: new list %d %r (%d tracks)", list_id, display, len(tracks)
                )
            else:
                list_id = row["id"]
                kept = await self._items(list_id)
                if name:
                    # Appending to a named list: its order stays, new tracks go last.
                    refs = [*kept, *(t.ref for t in tracks if t.ref not in kept)]
                    key = f"name:{name.casefold()}"  # no longer refreshed from one source
                else:
                    refs = [t.ref for t in tracks]  # refreshed: the source's order now
                merged = list(dict.fromkeys([*_sources(row["sources"]), *links]))
                await self._db.execute(
                    "UPDATE download_lists SET list_key = ?, title = ?, sources = ?,"
                    " updated_at = ? WHERE id = ?",
                    (key, title if not name else row["name"], json.dumps(merged), now, list_id),
                )
                await self._write_items(list_id, refs, kept, now)
                self._log.info("downloads: list %d %r updated", list_id, row["name"])
            ref = download_list_ref(list_id)
            await self._catalog.put_many(tracks, context=ref)
            await self._ids.node_id(ref)  # its wire id now: content changes can name it
        self._tree_changed()
        self._start_runner(list_id)
        found = await self.get_list(list_id)
        assert found is not None
        return found

    async def _unique_name(self, base: str) -> str:
        base = sanitize(base, max_len=_MAX_NAME_CHARS) or "Download"
        rows = await self._db.fetchall("SELECT name FROM download_lists")
        taken = {row["name"].casefold() for row in rows}
        if base.casefold() not in taken:
            return base
        number = 2
        while f"{base} ({number})".casefold() in taken:
            number += 1
        return f"{base} ({number})"

    async def _items(self, list_id: int) -> dict[str, tuple[str, str | None, str | None]]:
        """``ref -> (status, resolver, note)`` in list order."""
        rows = await self._db.fetchall(
            "SELECT track_ref, status, resolver, note FROM download_items"
            " WHERE list_id = ? ORDER BY position",
            (list_id,),
        )
        return {row["track_ref"]: (row["status"], row["resolver"], row["note"]) for row in rows}

    async def _write_items(
        self,
        list_id: int,
        refs: Sequence[str],
        kept: dict[str, tuple[str, str | None, str | None]],
        now: float,
    ) -> None:
        rows = []
        for position, ref in enumerate(refs):
            status, resolver, note = kept.get(ref, ("pending", None, None))
            rows.append((list_id, position, ref, status, resolver, note, now))
        async with self._db.transaction() as conn:
            await conn.execute("DELETE FROM download_items WHERE list_id = ?", (list_id,))
            await conn.executemany(
                "INSERT INTO download_items"
                " (list_id, position, track_ref, status, resolver, note, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )

    async def lists(self) -> list[DownloadList]:
        """Every list, newest first."""
        rows = await self._db.fetchall(
            f"{_LIST_SQL} GROUP BY l.id ORDER BY l.created_at DESC, l.id DESC"
        )
        return [_row_list(row, self._running(row["id"])) for row in rows]

    async def entries(self) -> list[DownloadsEntry]:
        """The Downloads folder's playlists, newest first."""
        return [DownloadsEntry(d.id, d.name, d.total) for d in await self.lists()]

    async def get_list(self, list_id: int) -> DownloadList | None:
        row = await self._db.fetchone(f"{_LIST_SQL} WHERE l.id = ? GROUP BY l.id", (list_id,))
        return None if row is None else _row_list(row, self._running(list_id))

    async def find(self, what: str) -> DownloadList | None:
        """The list named ``what`` (case-insensitively), else the one with that id, else
        the one fetched from that link."""
        text = what.strip()
        row = await self._db.fetchone(
            "SELECT id FROM download_lists WHERE name = ? COLLATE NOCASE", (text,)
        )
        if row is None and text.isascii() and text.isdigit():
            row = await self._db.fetchone(
                "SELECT id FROM download_lists WHERE id = ?", (int(text),)
            )
        if row is None:
            for item in await self.lists():
                if text in item.sources:
                    return item
            return None
        return await self.get_list(row["id"])

    async def track_refs(self, list_id: int) -> list[str]:
        """The list's tracks in source order."""
        rows = await self._db.fetchall(
            "SELECT track_ref FROM download_items WHERE list_id = ? ORDER BY position",
            (list_id,),
        )
        return [row["track_ref"] for row in rows]

    async def remove(self, what: str) -> DownloadList | None:
        """Remove the list ``find(what)`` finds (its playlist leaves the tree; downloaded
        files stay in the audio cache). None when there is no such list."""
        async with self._lock:
            found = await self.find(what)
            if found is None:
                return None
            task = self._runners.pop(found.id, None)
            self._rerun.discard(found.id)
            if task is not None and not task.done():
                task.cancel()
            await self._db.execute("DELETE FROM download_lists WHERE id = ?", (found.id,))
        self._log.info("downloads: removed list %d %r", found.id, found.name)
        self._tree_changed()
        self._notify_waiters()
        return found

    # -- acquiring -----------------------------------------------------------------------

    def _running(self, list_id: int) -> bool:
        task = self._runners.get(list_id)
        return task is not None and not task.done()

    def _start_runner(self, list_id: int) -> None:
        if self._state != "running":
            return
        if self._running(list_id):
            self._rerun.add(list_id)  # it may hold new pending tracks: one more pass
            return
        task = asyncio.create_task(self._run_list(list_id), name=f"downloads list {list_id}")
        self._runners[list_id] = task
        task.add_done_callback(functools.partial(self._runner_done, list_id))

    def _runner_done(self, list_id: int, task: asyncio.Task[None]) -> None:
        if self._runners.get(list_id) is task:
            del self._runners[list_id]
        if not task.cancelled() and task.exception() is not None:
            self._log.error("downloads: list %d failed", list_id, exc_info=task.exception())
        if list_id in self._rerun:
            self._rerun.discard(list_id)
            self._start_runner(list_id)
        self._notify_waiters()

    async def _run_list(self, list_id: int) -> None:
        rows = await self._db.fetchall(
            "SELECT track_ref FROM download_items WHERE list_id = ? AND status = 'pending'"
            " ORDER BY position",
            (list_id,),
        )
        pending = iter([row["track_ref"] for row in rows])

        async def worker() -> None:
            for ref in pending:
                async with self._slots:
                    await self._one(list_id, ref)

        count = min(self.workers, len(rows))
        if count:
            await asyncio.gather(*(worker() for _ in range(count)))
        info = await self.get_list(list_id)
        if info is not None and rows:
            self._log.info(
                "downloads: list %d %r: %d downloaded, %d already there, %d failed",
                list_id,
                info.name,
                info.downloaded,
                info.had,
                info.failed,
            )

    async def _one(self, list_id: int, ref: str) -> None:
        """Acquire one pending item and record how it went."""
        row = await self._db.fetchone(
            "SELECT status FROM download_items WHERE list_id = ? AND track_ref = ?",
            (list_id, ref),
        )
        if row is None or row["status"] != "pending":
            return  # removed, refreshed away, or done meanwhile
        track = await self._catalog.get(ref)
        if track is None:
            done = _Done("failed", note="the track is no longer known")
        else:
            try:
                done = await self._acquire(track)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log.exception("downloads: %s failed", ref)
                done = _Done("failed", note=f"error ({type(exc).__name__})")
        list_ref = download_list_ref(list_id)
        if done.status == "failed":
            await self._to_wanted(ref, list_ref, done)
        await self._record(list_id, ref, done, track)
        if done.status == "downloaded" and self._on_list_changed is not None:
            self._on_list_changed(list_ref)

    async def _acquire(self, track: Track) -> _Done:
        budget = self._config.eaas.resolve_budget_ms / 1000
        try:
            hit = await self._resolvers.resolve(track, budget_s=budget)
        except Exception:
            self._log.warning("downloads: resolving %s failed", track.ref, exc_info=True)
            hit = None
        if hit is not None:
            source = served_by(*hit)
            if self._on_source is not None:
                try:
                    await self._on_source(track, source)
                except Exception:
                    self._log.warning("downloads: noting the source of %s failed", track.ref)
            return _Done("had", resolver=source)
        acquire = getattr(self._resolvers, "acquire_now", None)
        outcome = await acquire(track) if callable(acquire) else None
        if outcome is None:
            return _Done("failed", note="the download layer is not running")
        status = getattr(outcome, "status", None)
        resolver = getattr(outcome, "resolver", None)
        if status == "resolved":
            return _Done("downloaded", resolver=resolver)
        note = sanitize(getattr(outcome, "note", None), max_len=_MAX_NOTE_CHARS) or str(status)
        return _Done("failed", resolver=resolver, note=note, retrying=status == "retrying")

    async def _to_wanted(self, ref: str, list_ref: str, done: _Done) -> None:
        """A failed track goes on Wanted, where retries go on as usual."""
        try:
            await self._wanted.add(ref, context=list_ref)
            await self._wanted.set_status(
                ref, "preparing" if done.retrying else "failed", done.note
            )
        except Exception:
            self._log.exception("downloads: could not put %s on Wanted", ref)
            return
        if self._on_wanted_changed is not None:
            self._on_wanted_changed()

    async def _record(self, list_id: int, ref: str, done: _Done, track: Track | None) -> None:
        note = done.note
        if done.retrying and note:
            note = f"{note} (retried later; on Wanted)"
        elif done.status == "failed":
            note = f"{note or 'failed'} (on Wanted)"
        await self._db.execute(
            "UPDATE download_items SET status = ?, resolver = ?, note = ?, updated_at = ?"
            " WHERE list_id = ? AND track_ref = ?",
            (done.status, done.resolver, note, self._clock.time(), list_id, ref),
        )
        await self._emit(list_id, ref, done.status, done.resolver, note, track)

    async def note_resolved(self, ref: str, resolver: str | None) -> None:
        """A prepare run resolved ``ref`` (a Wanted retry, a player's load): items that
        failed earlier are downloaded now, and their lists refresh."""
        rows = await self._db.fetchall(
            "SELECT list_id FROM download_items WHERE track_ref = ? AND status = 'failed'",
            (ref,),
        )
        if not rows:
            return
        await self._db.execute(
            "UPDATE download_items SET status = 'downloaded', resolver = ?, note = NULL,"
            " updated_at = ? WHERE track_ref = ? AND status = 'failed'",
            (resolver, self._clock.time(), ref),
        )
        track = await self._catalog.get(ref)
        for row in rows:
            list_id = row["list_id"]
            await self._emit(list_id, ref, "downloaded", resolver, None, track)
            if self._on_list_changed is not None:
                self._on_list_changed(download_list_ref(list_id))

    # -- progress ------------------------------------------------------------------------

    async def _emit(
        self,
        list_id: int,
        ref: str,
        status: ItemStatus,
        resolver: str | None,
        note: str | None,
        track: Track | None,
    ) -> None:
        row = await self._db.fetchone(
            "SELECT position, (SELECT count(*) FROM download_items WHERE list_id = ?) AS total"
            " FROM download_items WHERE list_id = ? AND track_ref = ?",
            (list_id, list_id, ref),
        )
        if row is None:
            return
        self._seq += 1
        self._events.append(
            DownloadEvent(
                seq=self._seq,
                list_id=list_id,
                position=row["position"] + 1,
                total=row["total"],
                ref=ref,
                label=track_label(track) if track is not None else ref,
                status=status,
                resolver=resolver,
                note=note,
            )
        )
        self._notify_waiters()

    def _notify_waiters(self) -> None:
        self._wake.set()
        self._wake = asyncio.Event()

    async def progress(
        self, list_id: int, since: int = 0, *, timeout: float = 0.0
    ) -> Progress | None:
        """The list and its events after ``since``; waits up to ``timeout`` seconds for
        one while the list is still being worked on. None for an unknown list."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        while True:
            wake = self._wake
            info = await self.get_list(list_id)
            if info is None:
                return None
            events = [e for e in self._events if e.list_id == list_id and e.seq > since]
            remaining = deadline - loop.time()
            if events or not info.running or remaining <= 0:
                return Progress(
                    download=info, events=events, seq=max([since, *(e.seq for e in events)])
                )
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(remaining):
                    await wake.wait()

    async def wait(self, list_id: int) -> None:
        """Wait until nothing works on the list any more (tests, the in-process CLI)."""
        while self._running(list_id):
            task = self._runners.get(list_id)
            if task is not None:
                await asyncio.wait({task})

    def _tree_changed(self) -> None:
        if self._on_tree_changed is not None:
            self._on_tree_changed()


async def _read_link(provider: Any, *, url: str) -> SourceList:
    result: SourceList = await provider.list_from_url(url)
    return result
