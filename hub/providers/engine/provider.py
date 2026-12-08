"""The Engine provider: the user's Engine DJ library (``[providers.engine] library``).

Reads ``<library>/Database2/m.db`` strictly read-only (``library.py``) and indexes its
tracks into the provider's track index; the hub's database holds the index, never
anything written to the library.

- **Browse**: "All tracks", then the persisted playlists and folders in Engine's order.
  A folder lists its child lists and, as in Engine, its own entries.
- **Search, lookup**: from the index (title, artists, mix, remixer, album, label, genre).
- **Audio**: owned files, served as they are by the Local resolver from
  ``extras["path"]``. A file that is missing (or a streaming track, whose "file" is a
  streaming cache) is left out, or listed as unavailable with ``include_missing``.
- **Owned matching** (``match_owned``): other providers' tracks are matched to these
  files by ``hub.resolve.owned`` (strict and version-aware), over an index rebuilt on
  every re-read. Candidates' ISRC tags are read lazily with mutagen and cached.
- **Performance data** (``performance``): Engine's own beat grid, overview waveform, hot
  cues and loops of a file, read from ``PerformanceData`` when that file is served.
- **Refresh**: read at start, then whenever ``m.db``'s modification time or size changes
  (checked every ``refresh_s``); each re-read calls ``notify_changed``.

Track keys are Engine's own track identity, ``<originDatabaseUuid>:<originTrackId>``: it
survives restarts, relocating a file and Engine's copies of the library to drives
(``Track.id`` does not: it is per database).
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path, PurePath
from typing import Any, ClassVar

from pydantic import Field, field_validator

from hub.core.engine_values import key_from_index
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
)
from hub.providers.base import (
    BaseProvider,
    NotFound,
    ProviderConfig,
    ProviderContext,
    ProviderPerformance,
)
from hub.providers.engine.library import (
    EngineLibraryError,
    EngineSnapshot,
    EngineTrackRow,
    database_path,
    db_signature,
    read_album_art,
    read_artwork_file,
    read_performance,
    read_snapshot,
)
from hub.providers.local.provider import MAX_FILTERED_POOL, matches_filters
from hub.providers.local.tags import TagReadError, read_tags, split_title_mix
from hub.resolve.base import MAX_FILE_SIZE, SUFFIX_TO_EXT
from hub.resolve.owned import OwnedIndex

PROVIDER_ID = "engine"
ALL_COLLECTION = "all"
LIST_PREFIX = "pl:"
ART_FILE_PREFIX = "art:"
ART_BLOB_PREFIX = "blob:"
TREE_CACHE_KEY = "tree"
ISRC_CACHE_PREFIX = "isrc:"
CACHE_FOREVER_S = 10 * 365 * 24 * 3600.0
LIST_TTL_S = 60.0
STOP_TIMEOUT_S = 5.0
STAT_TIMEOUT_S = 120.0  # stat'ing every file of a big library on a slow disk
PERF_TIMEOUT_S = 2.0


class EngineConfig(ProviderConfig):
    # The "Engine Library" folder (the one holding Database2/m.db).
    library: Path | None = None
    refresh_s: int = Field(default=60, ge=0)  # check m.db for changes; 0: read at start only
    include_missing: bool = False  # list tracks without a file as unavailable
    tag: str = "EN"  # shown as "[EN]" in the comment column and as "← EN" for matches
    read_timeout_s: float = Field(default=60.0, gt=0)  # one read of the whole database
    tag_timeout_s: float = Field(default=2.0, gt=0)  # one file's tags (ISRC for matching)

    @field_validator("tag")
    @classmethod
    def _short_tag(cls, value: str) -> str:
        value = value.strip()
        if not value or len(value) > 8:
            raise ValueError("tag must be 1 to 8 characters")
        return value


def _stat_files(paths: Sequence[str]) -> list[tuple[int, int] | None]:
    """``(size, mtime_ns)`` of each regular file, None when it is missing (blocking)."""
    out: list[tuple[int, int] | None] = []
    for path in paths:
        try:
            st = os.stat(path)
        except OSError:
            out.append(None)
            continue
        out.append((st.st_size, st.st_mtime_ns) if os.path.isfile(path) else None)
    return out


def _read_isrc(path: str) -> str | None:
    try:
        return read_tags(Path(path)).isrc
    except TagReadError:
        return None


def build_track(
    row: EngineTrackRow, stat: tuple[int, int] | None, *, cap: int = MAX_FILE_SIZE
) -> Track:
    """The indexed Track of one Engine track row (``stat``: its file, None when missing)."""
    raw_title = row.title or os.path.splitext(row.filename or os.path.basename(row.path))[0]
    title, mix = split_title_mix(raw_title)
    key = key_from_index(row.key) if row.key is not None else None
    ext = SUFFIX_TO_EXT.get(os.path.splitext(row.path)[1].lower())
    reason: str | None = None
    if row.streaming:
        reason = f"streaming track ({row.streaming})"
    elif stat is None:
        reason = "file missing"
    elif ext is None:
        reason = "not a format players load"
    elif not 0 < stat[0] <= cap:
        reason = "empty file" if stat[0] <= 0 else f"file is above the {cap}-byte limit"
    extras: dict[str, Any] = {
        "path": row.path,
        "ext": ext,
        "engine_id": row.id,
    }
    if stat is not None:
        extras["size"], extras["mtime_ns"] = stat
    if row.rating:
        extras["rating"] = row.rating
    if row.date_added:
        extras["date_added"] = row.date_added
    if row.year:
        extras["year"] = row.year
    if reason is not None:
        extras["unplayable_reason"] = reason
    artwork: ArtworkRef | None = None
    if row.art_hash:
        artwork = ArtworkRef(provider=PROVIDER_ID, key=ART_FILE_PREFIX + row.art_hash)
    elif row.art_id is not None:
        artwork = ArtworkRef(provider=PROVIDER_ID, key=f"{ART_BLOB_PREFIX}{row.art_id}")
    return Track(
        provider=PROVIDER_ID,
        key=row.identity,
        title=title,
        artists=[row.artist] if row.artist else [],
        mix=mix,
        remixers=[row.remixer] if row.remixer else [],
        album=row.album,
        label=row.label,
        genre=row.genre,
        bpm=row.bpm,
        key_camelot=key.camelot if key else None,
        key_text=key.text if key else None,
        duration_ms=row.length_s * 1000 if row.length_s else None,
        artwork=artwork,
        playable=reason is None,
        extras=extras,
    )


def _sort_key(track: Track) -> tuple[Any, ...]:
    artist = (track.artists[0] if track.artists else "").casefold()
    return (artist == "", artist, track.title.casefold(), track.key)


class EngineProvider(BaseProvider):
    id = PROVIDER_ID
    title = "Engine DJ"
    tag = "EN"
    capabilities = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    config_model = EngineConfig
    default_timeout_s = 10.0
    op_timeouts_s: ClassVar[Mapping[str, float]] = {
        "owned_match": 2.0,
        "performance": PERF_TIMEOUT_S + 0.5,
    }

    def __init__(self) -> None:
        super().__init__()
        self._cfg: EngineConfig | None = None
        self._library: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._read = asyncio.Event()
        self._signature: tuple[int, int] | None = None
        self._tree: dict[str, Any] | None = None
        self._owned = OwnedIndex(())
        self._isrc: dict[str, tuple[tuple[Any, ...], str | None]] = {}
        self._stopped = False
        self._reads = 0
        self._last_error: str | None = None
        self._last_read_at: datetime | None = None
        self._counts: dict[str, int] = {}

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        config = ctx.config
        if not isinstance(config, EngineConfig):
            config = EngineConfig.model_validate(config or {})
        self._cfg = config
        self.tag = config.tag  # type: ignore[misc]  # per instance: the configured tag
        if config.library is None:
            ctx.log.warning("engine: no library configured ([providers.engine] library)")
        else:
            self._library = str(PurePath(config.library.expanduser()))
        cached = await ctx.cache.get(TREE_CACHE_KEY)
        if isinstance(cached, dict):
            self._tree = cached
        # start() must return fast: the first read runs in the background.
        self._task = asyncio.create_task(self._loop(), name="engine-refresh")

    async def stop(self) -> None:
        self._stopped = True
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task}, timeout=STOP_TIMEOUT_S)

    async def health(self) -> ProviderHealth:
        ctx = self._ctx
        if ctx is None or self._cfg is None:
            return ProviderHealth(status=HealthStatus.DOWN, reason="not started")
        problems: list[str] = []
        if self._library is None:
            problems.append("no library configured")
        if self._last_error:
            problems.append(f"last read failed: {self._last_error}")
        counts = self._counts
        state = (
            f"{counts.get('tracks', 0)} tracks, {counts.get('playlists', 0)} playlists"
            if self._reads
            else "not read yet"
        )
        status = HealthStatus.DEGRADED if problems else HealthStatus.OK
        return ProviderHealth(
            status=status, reason="; ".join([*problems, state]), checked_at=ctx.clock.now()
        )

    def library_state(self) -> dict[str, Any]:
        """JSON-able state for diagnostics and tests."""
        return {
            "library": self._library,
            "reads": self._reads,
            "last_read_at": self._last_read_at.isoformat() if self._last_read_at else None,
            "last_error": self._last_error,
            "owned_files": len(self._owned),
            **self._counts,
        }

    async def wait_read(self, timeout: float | None = None) -> None:
        """Wait for the first read of this run to finish (successfully or not)."""
        await asyncio.wait_for(self._read.wait(), timeout)

    def request_refresh(self) -> None:
        self._wake.set()

    # -- reading the library -------------------------------------------------------------

    async def _loop(self) -> None:
        interval = self._cfg.refresh_s if self._cfg is not None else 0
        while not self._stopped:
            try:
                await self.refresh()
            except Exception:  # the loop must outlive any single bad read
                self.ctx.log.exception("engine: refresh failed")
            self._read.set()
            try:
                if interval > 0:
                    await asyncio.wait_for(self._wake.wait(), timeout=interval)
                else:
                    await self._wake.wait()
            except TimeoutError:
                pass
            self._wake.clear()

    async def refresh(self, *, force: bool = False) -> bool:
        """Re-read the library when ``m.db`` changed since the last read (or ``force``).
        True when it was read."""
        library, cfg = self._library, self._cfg
        if library is None or cfg is None or self._stopped:
            return False
        async with self._lock:
            ctx = self.ctx
            signature = await ctx.run_sync(db_signature, library, timeout=10.0)
            if signature is None:
                self._last_error = f"{database_path(library)} not found"
                return False
            if signature == self._signature and not force:
                return False
            try:
                snapshot = await ctx.run_sync(read_snapshot, library, timeout=cfg.read_timeout_s)
                stats = await ctx.run_sync(
                    _stat_files, [t.path for t in snapshot.tracks], timeout=STAT_TIMEOUT_S
                )
            except (EngineLibraryError, TimeoutError, OSError) as exc:
                self._last_error = str(exc) or type(exc).__name__
                ctx.log.warning("engine: could not read %s: %s", library, self._last_error)
                return False
            await self._index(snapshot, stats)
            self._signature = signature
            self._last_error = None
            self._reads += 1
            self._last_read_at = ctx.clock.now()
        if ctx.notify_changed is not None:
            ctx.notify_changed()
        return True

    async def _index(
        self, snapshot: EngineSnapshot, stats: Sequence[tuple[int, int] | None]
    ) -> None:
        cfg, index = self._cfg, self.ctx.index
        assert cfg is not None
        by_id: dict[int, Track] = {}
        skipped = 0
        for row, stat in zip(snapshot.tracks, stats, strict=True):
            track = build_track(row, stat)
            if track.playable or cfg.include_missing:
                by_id[row.id] = track
            else:
                skipped += 1
        tracks = list(by_id.values())
        await index.upsert(tracks)
        keep = {t.key for t in tracks}
        stale = (await index.keys()) - keep
        if stale:
            await index.delete(sorted(stale))
        await index.set_collection(ALL_COLLECTION, [t.key for t in sorted(tracks, key=_sort_key)])
        lists: dict[str, dict[str, Any]] = {}
        for pl in snapshot.playlists.values():
            keys = [by_id[i].key for i in pl.track_ids if i in by_id]
            await index.set_collection(f"{LIST_PREFIX}{pl.id}", list(dict.fromkeys(keys)))
            lists[str(pl.id)] = {
                "title": pl.title,
                "children": [c for c in pl.children if c in snapshot.playlists],
                "count": len(keys),
            }
        for name in await index.collections(LIST_PREFIX):
            if name[len(LIST_PREFIX) :] not in lists:
                await index.delete_collection(name)
        tree = {"roots": snapshot.roots, "lists": lists, "total": len(tracks)}
        self._tree = tree
        await self.ctx.cache.set(TREE_CACHE_KEY, tree, ttl_s=CACHE_FOREVER_S)
        self._owned = OwnedIndex(tracks)
        self._counts = {
            "tracks": len(tracks),
            "playlists": len(snapshot.playlists),
            "skipped_missing": skipped,
            "unresolved_entries": snapshot.unresolved_entries,
        }
        self.ctx.log.info(
            "engine: indexed %d tracks (%d without a file left out), %d playlists from %s",
            len(tracks),
            skipped,
            len(snapshot.playlists),
            self._library,
        )

    # -- browse --------------------------------------------------------------------------

    def _list_node(self, list_id: int | str) -> Node | None:
        lists = (self._tree or {}).get("lists", {})
        info = lists.get(str(list_id))
        if not isinstance(info, dict):
            return None
        children = [c for c in info.get("children", []) if str(c) in lists]
        return Node(
            provider=PROVIDER_ID,
            key=f"{LIST_PREFIX}{list_id}",
            title=str(info.get("title") or list_id),
            kind="folder" if children else "playlist",
            has_children=bool(children),
            track_count=int(info.get("count") or 0),
        )

    async def browse_roots(self) -> list[Node]:
        tree = self._tree or {}
        total = tree.get("total")
        if not isinstance(total, int):
            total = await self.ctx.index.collection_count(ALL_COLLECTION)
        nodes = [
            Node(
                provider=PROVIDER_ID,
                key=ALL_COLLECTION,
                title="All tracks",
                kind="playlist",
                track_count=total,
            )
        ]
        for list_id in tree.get("roots", []):
            node = self._list_node(list_id)
            if node is not None:
                nodes.append(node)
        return nodes

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        nodes: list[Node] = []
        if node_key != ALL_COLLECTION:
            list_id = node_key[len(LIST_PREFIX) :] if node_key.startswith(LIST_PREFIX) else ""
            info = (self._tree or {}).get("lists", {}).get(list_id)
            if not isinstance(info, dict):
                raise NotFound(f"no Engine playlist {node_key!r}")
            for child in info.get("children", []):
                node = self._list_node(child)
                if node is not None:
                    nodes.append(node)
        index = self.ctx.index
        offset, limit = max(0, page.offset), max(0, page.limit)
        total = await index.collection_count(node_key)
        tracks = await index.collection(node_key, offset, limit) if limit else []
        end = offset + len(tracks)
        return NodePage(
            nodes=nodes,
            tracks=tracks,
            total_tracks=total,
            next_offset=end if end < total else None,
            cache_ttl_s=LIST_TTL_S,
        )

    # -- search, lookup, artwork ---------------------------------------------------------

    async def search(self, q: SearchQuery) -> SearchPage:
        index = self.ctx.index
        text = q.text.strip()
        limit = max(0, q.limit)
        if not text and not q.filters:
            tracks: list[Track] = []
        elif not text:
            tracks = await index.filter(q.filters, limit)
        elif q.filters:
            pool = await index.search(text, min(max(limit * 4, 200), MAX_FILTERED_POOL))
            tracks = [t for t in pool if matches_filters(t, q.filters)][:limit]
        else:
            tracks = await index.search(text, limit)
        return SearchPage(tracks=tracks, cache_ttl_s=LIST_TTL_S)

    async def lookup(self, track_key: str) -> Track | None:
        return await self.ctx.index.get(track_key)

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        library = self._library
        if library is None:
            return None
        key = ref.key
        if key.startswith(ART_FILE_PREFIX):
            data: bytes | None = await self.ctx.run_sync(
                read_artwork_file, library, key[len(ART_FILE_PREFIX) :], timeout=5.0
            )
            return data
        if key.startswith(ART_BLOB_PREFIX) and key[len(ART_BLOB_PREFIX) :].isdigit():
            try:
                blob: bytes | None = await self.ctx.run_sync(
                    read_album_art, library, int(key[len(ART_BLOB_PREFIX) :]), timeout=5.0
                )
            except EngineLibraryError:
                return None
            return blob
        raise NotFound(f"no Engine artwork {key!r}")

    # -- owned files: matching and performance data --------------------------------------

    async def match_owned(self, track: Track) -> Track | None:
        """The library file that is unambiguously the same recording as ``track``."""
        if track.provider == PROVIDER_ID:
            return None
        found = await self._owned.match(track, self._isrc_of)
        if found.track is None:
            self.ctx.log.debug("engine: no owned file for %s (%s)", track.ref, found.reason)
            return None
        self.ctx.log.debug("engine: %s is %s (%s)", track.ref, found.track.key, found.reason)
        current = await self.ctx.index.get(found.track.key)
        return current if current is not None and current.playable else None

    async def _isrc_of(self, track: Track) -> str | None:
        path = track.extras.get("path")
        if not isinstance(path, str) or self._cfg is None:
            return None
        signature = (path, track.extras.get("size"), track.extras.get("mtime_ns"))
        cached = self._isrc.get(track.key)
        if cached is not None and cached[0] == signature:
            return cached[1]
        stored = await self.ctx.cache.get(ISRC_CACHE_PREFIX + track.key)
        if isinstance(stored, dict) and stored.get("sig") == list(signature):
            isrc = stored.get("isrc") if isinstance(stored.get("isrc"), str) else None
            self._isrc[track.key] = (signature, isrc)
            return isrc
        try:
            isrc = await self.ctx.run_sync(_read_isrc, path, timeout=self._cfg.tag_timeout_s)
        except TimeoutError:
            return None  # unknown this time; not cached
        self._isrc[track.key] = (signature, isrc)
        await self.ctx.cache.set(
            ISRC_CACHE_PREFIX + track.key,
            {"sig": list(signature), "isrc": isrc},
            ttl_s=CACHE_FOREVER_S,
        )
        return isrc

    async def performance(self, track_key: str) -> ProviderPerformance | None:
        """Engine's beat grid, overview, cues and loops of this track's file."""
        library = self._library
        track = await self.ctx.index.get(track_key)
        if library is None or track is None:
            return None
        engine_id = track.extras.get("engine_id")
        if not isinstance(engine_id, int):
            return None
        try:
            perf = await self.ctx.run_sync(
                read_performance, library, engine_id, timeout=PERF_TIMEOUT_S
            )
        except EngineLibraryError as exc:
            self.ctx.log.warning("engine: performance data of %s: %s", track_key, exc)
            return None
        if perf is None:
            return None
        return ProviderPerformance(
            beat_grid=perf.beat_data,
            overview=perf.overview,
            quick_cues=perf.quick_cues,
            loops=perf.loops,
            active_on_load_loops=perf.active_on_load_loops,
        )
