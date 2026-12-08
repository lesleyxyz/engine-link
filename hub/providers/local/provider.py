"""The Local provider: the user's own music folders, indexed with their tags.

Local is the only playable provider in phase 1. It proves the whole Engine load path
(GetTrack with the exact file size, HTTP range download, playback); its files are served
by ``hub.resolve.local.LocalResolver``, whose matcher also maps other providers' tracks to
owned files.

Tree: "All tracks", then one folder per configured root mirroring the directories that
hold music. Search, browse and lookup answer from the provider's track index, which the
scan loop keeps current (a first scan right after ``start``, then every
``rescan_interval_s``). Missing or unreadable roots make the provider *degraded*, never
fail it, and keep their previously indexed tracks.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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
from hub.core.musickeys import parse_key
from hub.providers.base import BaseProvider, NotFound, ProviderConfig, ProviderContext
from hub.providers.local.scanner import (
    ALL_COLLECTION,
    DIR_PREFIX,
    PROVIDER_ID,
    DirTree,
    LocalScanner,
    RootSpec,
    RootStatus,
    ScanReport,
    check_root,
    load_artwork,
    make_root_specs,
)
from hub.resolve.base import MAX_FILE_SIZE

DEFAULT_ARTWORK_FILENAMES = ("cover.jpg", "folder.jpg", "front.jpg", "cover.png", "folder.png")
ROOT_CHECK_TIMEOUT_S = 3.0
STOP_TIMEOUT_S = 5.0
LIST_TTL_S = 60.0  # browse and search results: rescans should show up within a minute
MAX_FILTERED_POOL = 2000


class LocalPathConfig(BaseModel):
    """One music root: a plain string in TOML, or a table ``{ path = "...", name = "..." }``.

    ``name`` (default: the directory's basename) is the folder title on the Live 4 and the
    first part of every track key below it, so keep it unchanged to keep ids stable when
    the files move to another drive or mount point.
    """

    model_config = ConfigDict(extra="forbid")

    path: Path
    name: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _from_string(cls, value: Any) -> Any:
        if isinstance(value, str | os.PathLike):
            return {"path": value}
        return value

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return value.strip() or None


class LocalConfig(ProviderConfig):
    paths: list[LocalPathConfig] = Field(default_factory=list)
    rescan_interval_s: int = Field(default=300, ge=0)  # 0: scan once at start only
    follow_symlinks: bool = False
    max_file_size: int = Field(default=MAX_FILE_SIZE, gt=0)  # capped at MAX_FILE_SIZE
    artwork_filenames: list[str] = Field(default_factory=lambda: list(DEFAULT_ARTWORK_FILENAMES))
    tag_timeout_s: float = Field(default=5.0, gt=0)

    @field_validator("paths", mode="before")
    @classmethod
    def _single_path(cls, value: Any) -> Any:
        if isinstance(value, str | os.PathLike | dict):
            return [value]
        return value

    @field_validator("artwork_filenames")
    @classmethod
    def _bare_names(cls, value: list[str]) -> list[str]:
        names = [v.strip() for v in value if v.strip()]
        for name in names:
            if "/" in name or "\\" in name or name in (".", ".."):
                raise ValueError(f"artwork_filenames must be plain file names, not {name!r}")
        return names


class LocalProvider(BaseProvider):
    id = PROVIDER_ID
    title = "Local"
    tag = None
    capabilities = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    config_model = LocalConfig
    default_timeout_s = 10.0

    def __init__(self) -> None:
        super().__init__()
        self._cfg: LocalConfig | None = None
        self._roots: list[RootSpec] = []
        self._root_status: dict[str, RootStatus] = {}
        self._root_errors: dict[str, str] = {}
        self._scanner: LocalScanner | None = None
        self._scan_task: asyncio.Task[None] | None = None
        self._scan_lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._scanned = asyncio.Event()
        self._tree: DirTree | None = None
        self._tree_lock = asyncio.Lock()
        self._scanning = False
        self._stopped = False
        self._scans = 0
        self._last_report: ScanReport | None = None
        self._last_error: str | None = None
        self._last_scan_at: datetime | None = None

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        config = ctx.config
        if not isinstance(config, LocalConfig):
            config = LocalConfig.model_validate(config or {})
        self._cfg = config
        self._roots = make_root_specs((p.path, p.name) for p in config.paths)
        if not self._roots:
            ctx.log.warning("local: no paths configured; nothing to scan")
        for outer, inner in nested_roots(self._roots):
            ctx.log.warning(
                "local: root %r lies inside root %r; its files are indexed twice",
                inner.name,
                outer.name,
            )
        await self._check_roots()
        self._scanner = LocalScanner(
            ctx,
            self._roots,
            follow_symlinks=config.follow_symlinks,
            max_file_size=config.max_file_size,
            artwork_filenames=config.artwork_filenames,
            tag_timeout_s=config.tag_timeout_s,
            log=ctx.log,
        )
        # Provider-owned: start() must return fast, the first scan can take minutes.
        self._scan_task = asyncio.create_task(self._scan_loop(), name="local-scan")

    async def stop(self) -> None:
        self._stopped = True
        task, self._scan_task = self._scan_task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task}, timeout=STOP_TIMEOUT_S)

    async def health(self) -> ProviderHealth:
        try:
            ctx = self._ctx
            if ctx is None or self._cfg is None:
                return ProviderHealth(status=HealthStatus.DOWN, reason="not started")
            problems: list[str] = []
            if not self._roots:
                problems.append("no paths configured")
            bad = [
                f"{name} ({self._root_errors.get(name) or status})"
                for name, status in self._root_status.items()
                if status != "ok"
            ]
            if bad:
                problems.append("unavailable: " + ", ".join(bad))
            if self._last_error:
                problems.append(f"last scan failed: {self._last_error}")
            state = self._describe_scan()
            status = HealthStatus.DEGRADED if problems else HealthStatus.OK
            return ProviderHealth(
                status=status, reason="; ".join([*problems, state]), checked_at=ctx.clock.now()
            )
        except Exception as exc:  # health() never raises
            return ProviderHealth(
                status=HealthStatus.DEGRADED, reason=f"health check failed: {type(exc).__name__}"
            )

    def scan_state(self) -> dict[str, Any]:
        """JSON-able scan status for diagnostics (``health()`` carries a summary)."""
        report = self._last_report
        return {
            "scanning": self._scanning,
            "scans": self._scans,
            "last_scan_at": self._last_scan_at.isoformat() if self._last_scan_at else None,
            "last_error": self._last_error,
            "roots": {
                r.name: {
                    "path": r.path,
                    "status": self._root_status.get(r.name, "ok"),
                    "error": self._root_errors.get(r.name),
                }
                for r in self._roots
            },
            "last_report": None
            if report is None
            else {
                "tracks": report.tracks,
                "files": report.files,
                "added": report.added,
                "updated": report.updated,
                "touched": report.touched,
                "removed": report.removed,
                "kept": report.kept,
                "tag_errors": report.tag_errors,
                "failed_dirs": report.failed_dirs,
                "skipped": report.skipped,
                "duration_s": round(report.duration_s, 3),
            },
        }

    # -- scanning ------------------------------------------------------------------------

    async def rescan(self) -> ScanReport | None:
        """Scan now (after any scan in progress). None if the scan failed."""
        return await self._scan_now()

    def request_rescan(self) -> None:
        """Wake the scan loop early (e.g. from a filesystem watcher)."""
        self._wake.set()

    async def wait_scanned(self, timeout: float | None = None) -> None:
        """Wait for the first scan of this run to finish (successfully or not)."""
        await asyncio.wait_for(self._scanned.wait(), timeout)

    async def _scan_loop(self) -> None:
        interval = self._cfg.rescan_interval_s if self._cfg is not None else 0
        while True:
            try:
                await self._scan_now()
            except Exception:  # the loop must outlive any single bad scan
                self.ctx.log.exception("local scan loop error")
            self._scanned.set()
            # Real time on purpose (not ctx.clock): the wait must also be wakeable.
            try:
                if interval > 0:
                    await asyncio.wait_for(self._wake.wait(), timeout=interval)
                else:
                    await self._wake.wait()
            except TimeoutError:
                pass
            self._wake.clear()

    async def _scan_now(self) -> ScanReport | None:
        scanner = self._scanner
        if scanner is None or self._stopped:
            return None
        async with self._scan_lock:
            self._scanning = True
            try:
                report = await scanner.scan()
            except Exception as exc:
                self._last_error = f"{type(exc).__name__}: {exc}"
                self.ctx.log.exception("local scan failed")
                return None
            finally:
                self._scanning = False
                self._scans += 1
                self._last_scan_at = self.ctx.clock.now()
            self._last_error = None
            self._last_report = report
            for root in self._roots:
                self._set_root_status(
                    root, report.roots.get(root.name, "ok"), report.root_errors.get(root.name)
                )
            if report.tree is not None:
                self._tree = report.tree
            return report

    async def _check_roots(self) -> None:
        async def check(root: RootSpec) -> tuple[RootStatus, str | None]:
            try:
                return await self.ctx.run_sync(check_root, root.path, timeout=ROOT_CHECK_TIMEOUT_S)
            except TimeoutError:
                return "timeout", f"no answer within {ROOT_CHECK_TIMEOUT_S:g} s"
            except Exception as exc:
                return "error", f"{type(exc).__name__}: {exc}"

        results = await asyncio.gather(*(check(root) for root in self._roots))
        for root, (status, error) in zip(self._roots, results, strict=True):
            self._set_root_status(root, status, error)

    def _set_root_status(self, root: RootSpec, status: RootStatus, error: str | None) -> None:
        previous = self._root_status.get(root.name)
        self._root_status[root.name] = status
        if error and status != "ok":
            self._root_errors[root.name] = error
        else:
            self._root_errors.pop(root.name, None)
        if status == previous:
            return
        if status != "ok":
            self.ctx.log.warning(
                "local: root %r (%s) is unavailable: %s; keeping its indexed tracks",
                root.name,
                root.path,
                error or status,
            )
        elif previous is not None:
            self.ctx.log.info("local: root %r (%s) is available again", root.name, root.path)

    def _describe_scan(self) -> str:
        tracks = self._tree.total if self._tree is not None else None
        if self._scanning:
            if self._scans == 0:
                return "first scan in progress"
            return f"{tracks} tracks; scanning"
        report = self._last_report
        if report is None:
            return "not scanned yet" if self._scans == 0 else f"{tracks} tracks"
        return f"{report.tracks} tracks; last scan took {report.duration_s:.1f} s"

    # -- browse --------------------------------------------------------------------------

    async def _ensure_tree(self) -> DirTree:
        tree = self._tree
        if tree is not None:
            return tree
        async with self._tree_lock:
            if self._tree is None:
                if self._scanner is None:
                    raise RuntimeError("local provider used before start()")
                loaded = await self._scanner.load_tree()
                if self._tree is None:  # a scan may have finished meanwhile
                    self._tree = loaded
            return self._tree

    def _dir_node(self, tree: DirTree, directory: str) -> Node:
        return Node(
            provider=PROVIDER_ID,
            key=DIR_PREFIX + directory,
            title=directory.rpartition("/")[2],
            kind="folder",
            has_children=bool(tree.children.get(directory)),
            track_count=tree.own.get(directory, 0),
        )

    async def browse_roots(self) -> list[Node]:
        tree = await self._ensure_tree()
        nodes = [
            Node(
                provider=PROVIDER_ID,
                key=ALL_COLLECTION,
                title="All tracks",
                kind="playlist",
                track_count=tree.total,
            )
        ]
        for name in tree.roots:
            node = self._dir_node(tree, name)
            nodes.append(node.model_copy(update={"has_children": True}))
        return nodes

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        tree = await self._ensure_tree()
        if node_key == ALL_COLLECTION:
            nodes: list[Node] = []
        elif node_key.startswith(DIR_PREFIX) and tree.has(node_key[len(DIR_PREFIX) :]):
            directory = node_key[len(DIR_PREFIX) :]
            nodes = [self._dir_node(tree, child) for child in tree.children.get(directory, ())]
        else:
            raise NotFound(f"no local folder {node_key!r}")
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
            # The index has no combined text + filter query: over-fetch, then filter.
            pool = await index.search(text, min(max(limit * 4, 200), MAX_FILTERED_POOL))
            tracks = [t for t in pool if matches_filters(t, q.filters)][:limit]
        else:
            tracks = await index.search(text, limit)
        return SearchPage(tracks=tracks, cache_ttl_s=LIST_TTL_S)

    async def lookup(self, track_key: str) -> Track | None:
        return await self.ctx.index.get(track_key)

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        track = await self.ctx.index.get(ref.key)
        if track is None:
            raise NotFound(f"no local track {ref.key!r}")
        path = track.extras.get("path")
        if not isinstance(path, str) or not path or self._cfg is None:
            return None
        try:
            data: bytes | None = await self.ctx.run_sync(
                load_artwork,
                path,
                timeout=self._cfg.tag_timeout_s,
                artwork_filenames=self._cfg.artwork_filenames,
            )
        except TimeoutError:
            self.ctx.log.warning("local: reading the artwork of %s timed out", path)
            return None
        return data


def nested_roots(roots: Sequence[RootSpec]) -> list[tuple[RootSpec, RootSpec]]:
    """``(outer, inner)`` pairs of configured roots where one contains the other."""
    norm = [(r, os.path.normcase(r.path).rstrip("\\/") + os.sep) for r in roots]
    return [
        (outer, inner)
        for outer, outer_path in norm
        for inner, inner_path in norm
        if outer is not inner and inner_path.startswith(outer_path)
    ]


def matches_filters(track: Track, filters: Sequence[TrackFilter]) -> bool:
    """Same rules as ``TrackIndexView.filter``: OR within a filter's values, AND across
    filters; artist matches any of the track's artists; BPM compares rounded values;
    keys accept any spelling ``parse_key`` understands."""
    for f in filters:
        wanted = {v.casefold() for v in f.values}
        if f.field == "genre":
            ok = track.genre is not None and track.genre.casefold() in wanted
        elif f.field == "album":
            ok = track.album is not None and track.album.casefold() in wanted
        elif f.field == "artist":
            ok = any(a.casefold() in wanted for a in track.artists)
        elif f.field == "bpm":
            bpms: set[int] = set()
            for value in f.values:
                try:
                    bpms.add(round(float(value.replace(",", "."))))
                except ValueError:
                    continue
            ok = track.bpm is not None and round(track.bpm) in bpms
        else:
            keys = {k.camelot for k in (parse_key(v) for v in f.values) if k is not None}
            ok = track.key_camelot in keys
        if not ok:
            return False
    return True
