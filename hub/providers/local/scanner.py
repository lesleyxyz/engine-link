"""Filesystem walking and incremental indexing for the Local provider.

Division of labour, so a 50k-file library never holds the event loop:

- ``walk_root`` lists one configured root with ``os.scandir`` in a worker thread.
- ``plan_scan`` diffs the walk against what the index already holds (size and mtime_ns
  from each track's extras), also in a thread.
- ``LocalScanner.scan`` reads tags only for new or changed files (one ``ctx.run_sync``
  call per file, a few at a time, each under ``tag_timeout_s``), writes the index in
  batches of about 500 and rebuilds the collections: ``"all"`` and one ``"dir:<dir>"``
  per directory holding that directory's own tracks.

Keys: a track is ``ROOT/relative/posix/path.ext`` (NFC), a directory ``ROOT/relative/dir``
and its node / collection ``dir:ROOT/relative/dir``. Root names never contain ``/``.

A root or directory that cannot be listed (unplugged drive, flaky share, permissions)
keeps its previously indexed tracks: an outage must not empty the library.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import stat
import unicodedata
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, TypeVar

from hub.core.models import ArtworkRef, Track
from hub.core.text import join_artists, normalize_query, sanitize
from hub.providers.base import ProviderContext
from hub.providers.local.tags import (
    TagInfo,
    TagReadError,
    metadata_from_filename,
    read_artwork,
    read_tags,
    split_title_mix,
)
from hub.resolve.base import MAX_FILE_SIZE, SUFFIX_TO_EXT, AudioExt

T = TypeVar("T")

PROVIDER_ID = "local"
ALL_COLLECTION = "all"
DIR_PREFIX = "dir:"
BATCH_SIZE = 500
TAG_READ_CONCURRENCY = 3  # the thread pool is shared with every other provider
WALK_CONCURRENCY = 2  # roots listed at once (each walk holds a pool thread throughout)
WALK_TIMEOUT_S = 1800.0
MAX_DEPTH = 64
MAX_COVER_BYTES = 16 * 1024 * 1024
# Tag errors worth retrying on the next scan even though the file did not change.
RETRY_TAG_ERRORS = frozenset({"timeout", "io", "error"})
# Never descend into these (besides any dot-entry such as ".Trashes" or "._x.mp3").
SKIP_NAMES = frozenset({"$recycle.bin", "system volume information", "@eadir", "#recycle"})

RootStatus = Literal["ok", "missing", "unreadable", "not_a_directory", "timeout", "error"]


@dataclass(frozen=True, slots=True)
class RootSpec:
    name: str  # unique, no "/", the first component of every key below it
    path: str  # absolute


@dataclass(frozen=True, slots=True)
class FileEntry:
    key: str  # "ROOT/rel/path.ext", NFC
    path: str  # absolute path with the real (unnormalized) names
    root: str
    dir: str  # "ROOT/rel"
    name: str  # NFC file name
    size: int
    mtime_ns: int
    ext: AudioExt


@dataclass(slots=True)
class WalkResult:
    root: RootSpec
    status: RootStatus = "ok"
    error: str | None = None
    files: list[FileEntry] = field(default_factory=list)
    covers: dict[str, str] = field(default_factory=dict)  # dir -> real cover file name
    failed_dirs: list[str] = field(default_factory=list)  # dirs that could not be listed
    skipped: int = 0  # names that are not valid Unicode, or files that vanished mid-walk


@dataclass(frozen=True, slots=True)
class FileState:
    """What a rescan needs to know about one indexed track, without the Track itself."""

    path: str
    dir: str
    name: str
    size: int  # -1 when unknown: forces a re-read
    mtime_ns: int
    playable: bool
    art: bool  # an ArtworkRef is set
    embedded_art: bool
    retry: bool  # the last tag read failed in a way worth retrying
    artist_sort: str
    title_sort: str
    disc_no: int | None
    track_no: int | None

    @classmethod
    def from_track(cls, track: Track) -> FileState:
        extras = track.extras or {}
        directory, _, name = track.key.rpartition("/")
        size, mtime_ns = _int_or_none(extras.get("size")), _int_or_none(extras.get("mtime_ns"))
        path = extras.get("path")
        if size is None or mtime_ns is None or not isinstance(path, str):
            # Written by something else (or an older version): forces a re-read.
            size, mtime_ns = -1, -1
        return cls(
            path=path if isinstance(path, str) else "",
            dir=directory,
            name=name,
            size=size,
            mtime_ns=mtime_ns,
            playable=track.playable,
            art=track.artwork is not None,
            embedded_art=bool(extras.get("embedded_art")),
            retry=extras.get("tag_error") in RETRY_TAG_ERRORS,
            artist_sort=normalize_query(join_artists(track.artists)),
            title_sort=normalize_query(f"{track.title} {track.mix or ''}"),
            disc_no=_int_or_none(extras.get("disc_no")),
            track_no=_int_or_none(extras.get("track_no")),
        )


@dataclass(slots=True)
class ScanPlan:
    seen: dict[str, FileEntry]
    covers: dict[str, str]
    to_read: list[FileEntry]  # new or changed: read tags
    to_touch: list[FileEntry]  # unchanged content, but path / artwork / playability moved
    removed: list[str]  # gone from disk
    kept: list[str]  # not seen, but inside a root or directory that could not be listed
    duplicates: int


@dataclass(frozen=True, slots=True)
class DirTree:
    """The directory tree browse serves, derived from the indexed tracks.

    Only directories holding tracks (directly or below) appear; every configured root
    appears even when it is empty or unavailable, so the tree stays stable.
    """

    roots: tuple[str, ...]
    children: Mapping[str, tuple[str, ...]]  # dir -> child dirs, natural order
    own: Mapping[str, int]  # dir -> number of its own tracks
    total: int  # tracks in "all"

    def has(self, directory: str) -> bool:
        return directory in self.own or directory in self.children or directory in self.roots

    @classmethod
    def build(cls, roots: Sequence[str], own_counts: Mapping[str, int], total: int) -> DirTree:
        root_set = set(roots)
        kids: dict[str, set[str]] = {}
        own: dict[str, int] = {}
        for directory, count in own_counts.items():
            if count <= 0 or directory.split("/", 1)[0] not in root_set:
                continue
            own[directory] = count
            child = directory
            while True:
                parent, sep, _ = child.rpartition("/")
                if not sep:
                    break
                siblings = kids.setdefault(parent, set())
                if child in siblings:
                    break  # the rest of the chain is already linked
                siblings.add(child)
                child = parent
        children = {
            d: tuple(sorted(c, key=lambda x: natural_key(x.rpartition("/")[2])))
            for d, c in kids.items()
        }
        return cls(roots=tuple(roots), children=children, own=own, total=total)


@dataclass(frozen=True, slots=True)
class ScanReport:
    ok: bool
    error: str | None
    roots: dict[str, RootStatus]
    root_errors: dict[str, str]
    files: int  # audio files seen on disk this scan
    tracks: int  # tracks indexed after the scan
    added: int
    updated: int  # changed on disk: tags re-read
    touched: int  # same content; path, artwork or playability updated without a re-read
    removed: int
    kept: int  # not seen but kept because their folder could not be listed
    tag_errors: int
    failed_dirs: int
    skipped: int  # undecodable or clashing names, files that vanished mid-walk
    duration_s: float
    tree: DirTree | None


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------

_DIGITS_RE = re.compile(r"(\d+)")


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def natural_key(text: str) -> list[Any]:
    """Sort key where "Disc 2" < "Disc 10". Even positions are text, odd ones numbers."""
    parts: list[Any] = _DIGITS_RE.split(text.casefold())
    for i in range(1, len(parts), 2):
        parts[i] = int(parts[i])
    return parts


def chunks(items: Sequence[T], size: int = BATCH_SIZE) -> Iterator[Sequence[T]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def clean_name(name: str) -> str | None:
    """NFC form of a file or directory name; None if it holds undecodable bytes (lone
    surrogates), which could not be stored or sent to Engine."""
    try:
        name.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return unicodedata.normalize("NFC", name)


def clean_root_name(name: str) -> str:
    text = sanitize(name).replace("/", "-").replace("\\", "-").strip(" .-")
    return text or "Music"


def make_root_specs(paths: Iterable[tuple[Path | str, str | None]]) -> list[RootSpec]:
    """Absolute roots with unique names: the configured name or the directory's basename,
    de-duplicated case-insensitively as "Music", "Music-2", ..."""
    used: set[str] = set()
    specs: list[RootSpec] = []
    for raw_path, configured in paths:
        path = os.path.abspath(os.path.expanduser(os.fspath(raw_path)))
        p = Path(path)
        base = clean_root_name(configured or p.name or p.drive.rstrip(":") or "Music")
        name, n = base, 2
        while name.casefold() in used:
            name, n = f"{base}-{n}", n + 1
        used.add(name.casefold())
        specs.append(RootSpec(name=name, path=path))
    return specs


def check_root(path: str) -> tuple[RootStatus, str | None]:
    """Quick availability check for ``start()``: exists, is a directory, can be listed."""
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return "missing", "does not exist"
    except PermissionError as exc:
        return "unreadable", exc.strerror or str(exc)
    except OSError as exc:
        return "error", exc.strerror or str(exc)
    if not stat.S_ISDIR(st.st_mode):
        return "not_a_directory", "not a directory"
    try:
        with os.scandir(path):
            pass
    except PermissionError as exc:
        return "unreadable", exc.strerror or str(exc)
    except OSError as exc:
        return "error", exc.strerror or str(exc)
    return "ok", None


def under_any(directory: str, prefixes: set[str]) -> bool:
    """True if ``directory`` or one of its ancestors is in ``prefixes``."""
    while True:
        if directory in prefixes:
            return True
        parent, sep, _ = directory.rpartition("/")
        if not sep:
            return False
        directory = parent


# --------------------------------------------------------------------------------------
# Walking (worker thread)
# --------------------------------------------------------------------------------------


def walk_root(
    root: RootSpec,
    *,
    follow_symlinks: bool,
    artwork_filenames: Sequence[str],
    max_depth: int = MAX_DEPTH,
) -> WalkResult:
    """List every playable file below ``root`` (blocking; run it in a thread)."""
    result = WalkResult(root=root)
    try:
        st = os.stat(root.path)  # a symlinked root is fine even without follow_symlinks
    except FileNotFoundError:
        result.status, result.error = "missing", "does not exist"
        return result
    except PermissionError as exc:
        result.status, result.error = "unreadable", exc.strerror or str(exc)
        return result
    except OSError as exc:
        result.status, result.error = "error", exc.strerror or str(exc)
        return result
    if not stat.S_ISDIR(st.st_mode):
        result.status, result.error = "not_a_directory", "not a directory"
        return result

    cover_rank = {name.casefold(): i for i, name in enumerate(artwork_filenames)}
    # Directory identities already walked. Guards against symlink and junction loops
    # (and bind mounts), which would otherwise recurse forever.
    visited: set[tuple[int, int] | str] = {_dir_identity(root.path, st)}
    stack: list[tuple[str, str, int]] = [(root.path, root.name, 0)]
    while stack:
        dir_path, dir_key, depth = stack.pop()
        try:
            with os.scandir(dir_path) as it:
                entries = list(it)
        except OSError as exc:
            result.failed_dirs.append(dir_key)
            if dir_key == root.name:
                result.status = "unreadable" if isinstance(exc, PermissionError) else "error"
                result.error = exc.strerror or str(exc)
            continue
        cover: tuple[int, str] | None = None
        subdirs: list[tuple[str, str, str]] = []  # (sort name, path, key)
        for entry in entries:
            name = entry.name
            if name.startswith(".") or name.casefold() in SKIP_NAMES:
                continue
            nfc = clean_name(name)
            if nfc is None:
                result.skipped += 1
                continue
            try:
                if entry.is_dir(follow_symlinks=follow_symlinks):
                    if not follow_symlinks and (entry.is_symlink() or entry.is_junction()):
                        continue
                    if depth < max_depth:
                        subdirs.append((nfc, entry.path, f"{dir_key}/{nfc}"))
                    continue
                if not entry.is_file(follow_symlinks=follow_symlinks):
                    continue
            except OSError:
                continue
            rank = cover_rank.get(nfc.casefold())
            if rank is not None and (cover is None or rank < cover[0]):
                cover = (rank, name)
            ext = SUFFIX_TO_EXT.get(os.path.splitext(nfc)[1].lower())
            if ext is None:
                continue
            try:
                fst = entry.stat(follow_symlinks=follow_symlinks)
            except OSError:
                result.skipped += 1  # vanished or unreadable between listing and stat
                continue
            result.files.append(
                FileEntry(
                    key=f"{dir_key}/{nfc}",
                    path=entry.path,
                    root=root.name,
                    dir=dir_key,
                    name=nfc,
                    size=fst.st_size,
                    mtime_ns=fst.st_mtime_ns,
                    ext=ext,
                )
            )
        if cover is not None:
            result.covers[dir_key] = cover[1]
        subdirs.sort(key=lambda s: natural_key(s[0]), reverse=True)  # stack pops in order
        for _, sub_path, sub_key in subdirs:
            try:
                ident = _dir_identity(sub_path, os.stat(sub_path))
            except OSError:
                result.failed_dirs.append(sub_key)
                continue
            if ident in visited:
                continue
            visited.add(ident)
            stack.append((sub_path, sub_key, depth + 1))
    return result


def _dir_identity(path: str, st: os.stat_result) -> tuple[int, int] | str:
    """(device, inode), or the resolved path where the filesystem reports no inode
    numbers (some network and FUSE filesystems on Windows report 0 for every file)."""
    if st.st_ino:
        return st.st_dev, st.st_ino
    return os.path.normcase(os.path.realpath(path))


def find_folder_cover(directory: str, artwork_filenames: Sequence[str]) -> str | None:
    """Path of the first configured cover file in ``directory`` (case-insensitive)."""
    rank = {name.casefold(): i for i, name in enumerate(artwork_filenames)}
    best: tuple[int, str] | None = None
    try:
        with os.scandir(directory) as it:
            for entry in it:
                r = rank.get(unicodedata.normalize("NFC", entry.name).casefold())
                if r is not None and (best is None or r < best[0]) and entry.is_file():
                    best = (r, entry.path)
    except OSError:
        return None
    return None if best is None else best[1]


def load_artwork(path: str, *, artwork_filenames: Sequence[str]) -> bytes | None:
    """Embedded art, else the folder cover next to the file (blocking)."""
    data = read_artwork(Path(path))
    if data:
        return data
    cover = find_folder_cover(os.path.dirname(path), artwork_filenames)
    if cover is None:
        return None
    try:
        if os.path.getsize(cover) > MAX_COVER_BYTES:
            return None
        with open(cover, "rb") as fh:
            return fh.read() or None
    except OSError:
        return None


# --------------------------------------------------------------------------------------
# Tracks (worker thread)
# --------------------------------------------------------------------------------------


def unplayable_reason(size: int, cap: int) -> str | None:
    if size <= 0:
        return "empty file"
    if size > cap:
        return f"file is {size} bytes, above the {cap}-byte per-file limit"
    return None


def build_track(
    entry: FileEntry,
    info: TagInfo | None,
    *,
    cap: int,
    folder_cover: bool,
    tag_error: str | None = None,
) -> Track:
    """The indexed Track for one file: tags first, the filename for whatever is missing."""
    stem = os.path.splitext(entry.name)[0]
    from_name = metadata_from_filename(stem)
    if info is not None and info.title:
        title, mix = info.title, info.mix
    else:
        title, mix = split_title_mix(from_name.title)
    artists = info.artists if info is not None and info.artists else from_name.artists
    track_no = (info.track_no if info is not None else None) or from_name.track_no
    embedded = bool(info is not None and info.has_artwork)
    reason = unplayable_reason(entry.size, cap)
    extras: dict[str, Any] = {
        "path": entry.path,
        "size": entry.size,
        "mtime_ns": entry.mtime_ns,
        "ext": entry.ext,
        "root": entry.root,
        "track_no": track_no,
        "disc_no": info.disc_no if info is not None else None,
        "embedded_art": embedded,
    }
    if info is not None and info.year is not None:
        extras["year"] = info.year
    if tag_error is not None:
        extras["tag_error"] = tag_error
    if reason is not None:
        extras["unplayable_reason"] = reason
    return Track(
        provider=PROVIDER_ID,
        key=entry.key,
        title=title,
        artists=artists,
        mix=mix,
        remixers=info.remixers if info is not None else [],
        album=info.album if info is not None else None,
        label=info.label if info is not None else None,
        genre=info.genre if info is not None else None,
        bpm=info.bpm if info is not None else None,
        key_camelot=info.key_camelot if info is not None else None,
        key_text=info.key_text if info is not None else None,
        duration_ms=info.duration_ms if info is not None else None,
        release_date=info.release_date if info is not None else None,
        isrc=info.isrc if info is not None else None,
        artwork=ArtworkRef(provider=PROVIDER_ID, key=entry.key)
        if embedded or folder_cover
        else None,
        playable=reason is None,
        extras=extras,
    )


def read_file_track(
    entry: FileEntry, *, cap: int, folder_cover: bool
) -> tuple[Track, FileState, str | None]:
    """Read one file's tags and build its Track (blocking). Never raises for bad files:
    they get filename-derived metadata and ``extras["tag_error"]``. Returns the error
    message for logging, if any."""
    message: str | None = None
    error: str | None = None
    info: TagInfo | None
    try:
        info = read_tags(Path(entry.path))
    except TagReadError as exc:
        info, message = None, str(exc)
        error = "io" if exc.transient else "unreadable"
    track = build_track(entry, info, cap=cap, folder_cover=folder_cover, tag_error=error)
    return track, FileState.from_track(track), message


def touch_track(track: Track, entry: FileEntry, *, cap: int, folder_cover: bool) -> Track:
    """Refresh the file-derived fields of an unchanged file without re-reading its tags."""
    extras = dict(track.extras)
    reason = unplayable_reason(entry.size, cap)
    extras.update(path=entry.path, size=entry.size, mtime_ns=entry.mtime_ns, root=entry.root)
    if reason is None:
        extras.pop("unplayable_reason", None)
    else:
        extras["unplayable_reason"] = reason
    has_art = bool(extras.get("embedded_art")) or folder_cover
    return track.model_copy(
        update={
            "extras": extras,
            "playable": reason is None,
            "artwork": ArtworkRef(provider=PROVIDER_ID, key=entry.key) if has_art else None,
        }
    )


# --------------------------------------------------------------------------------------
# Planning and collections (pure; run in a thread for big libraries)
# --------------------------------------------------------------------------------------


def plan_scan(walks: Sequence[WalkResult], known: Mapping[str, FileState], *, cap: int) -> ScanPlan:
    seen: dict[str, FileEntry] = {}
    covers: dict[str, str] = {}
    failed: set[str] = set()
    duplicates = 0
    for walk in walks:
        covers.update(walk.covers)
        failed.update(walk.failed_dirs)
        if walk.status != "ok":
            failed.add(walk.root.name)
        for entry in walk.files:
            if entry.key in seen:
                duplicates += 1  # two names that are equal once NFC-normalized
                continue
            seen[entry.key] = entry
    to_read: list[FileEntry] = []
    to_touch: list[FileEntry] = []
    for key, entry in seen.items():
        prev = known.get(key)
        if prev is None or prev.size != entry.size or prev.mtime_ns != entry.mtime_ns or prev.retry:
            to_read.append(entry)
            continue
        wants_art = prev.embedded_art or entry.dir in covers
        playable = unplayable_reason(entry.size, cap) is None
        if prev.path != entry.path or prev.art != wants_art or prev.playable != playable:
            to_touch.append(entry)
    removed: list[str] = []
    kept: list[str] = []
    for key, state in known.items():
        if key not in seen:
            (kept if under_any(state.dir, failed) else removed).append(key)
    return ScanPlan(seen, covers, to_read, to_touch, removed, kept, duplicates)


def _all_sort_key(item: tuple[str, FileState]) -> tuple[Any, ...]:
    key, s = item
    return (s.artist_sort == "", s.artist_sort, s.title_sort, key)


def _dir_sort_key(item: tuple[str, FileState]) -> tuple[Any, ...]:
    key, s = item
    return (s.track_no is None, s.disc_no or 0, s.track_no or 0, natural_key(s.name), key)


def build_collections(states: Mapping[str, FileState]) -> dict[str, list[str]]:
    """``"all"`` by artist then title (unknown artists last); one ``"dir:<dir>"`` per
    directory with its own tracks by disc, track number, then filename."""
    collections: dict[str, list[str]] = {
        ALL_COLLECTION: [k for k, _ in sorted(states.items(), key=_all_sort_key)]
    }
    by_dir: dict[str, list[tuple[str, FileState]]] = {}
    for item in states.items():
        by_dir.setdefault(item[1].dir, []).append(item)
    for directory, items in by_dir.items():
        items.sort(key=_dir_sort_key)
        collections[DIR_PREFIX + directory] = [k for k, _ in items]
    return collections


def build_tree(roots: Sequence[str], states: Mapping[str, FileState]) -> DirTree:
    return DirTree.build(roots, Counter(s.dir for s in states.values()), len(states))


# --------------------------------------------------------------------------------------
# The scanner
# --------------------------------------------------------------------------------------


class LocalScanner:
    """Incremental scanner. Not reentrant: the provider serializes ``scan()`` calls."""

    def __init__(
        self,
        ctx: ProviderContext,
        roots: Sequence[RootSpec],
        *,
        follow_symlinks: bool,
        max_file_size: int,
        artwork_filenames: Sequence[str],
        tag_timeout_s: float,
        log: logging.Logger,
    ) -> None:
        self._ctx = ctx
        self._roots = list(roots)
        self._follow_symlinks = follow_symlinks
        self._cap = max(1, min(max_file_size, MAX_FILE_SIZE))
        self._artwork_filenames = list(artwork_filenames)
        self._tag_timeout_s = tag_timeout_s
        self._log = log
        self._known: dict[str, FileState] | None = None  # mirrors the index after a scan
        self._written: dict[str, list[str]] | None = None  # collections as last written
        self._reported_failures: set[str] = set()
        self._sem = asyncio.Semaphore(TAG_READ_CONCURRENCY)
        self._walk_sem = asyncio.Semaphore(WALK_CONCURRENCY)
        self._scans = 0
        self._last_skipped = (0, 0)
        self._retrying: set[str] = set()

    @property
    def cap(self) -> int:
        return self._cap

    async def load_tree(self) -> DirTree:
        """The tree as the index holds it now (before the first scan of this run)."""
        index = self._ctx.index
        counts = await index.collections(DIR_PREFIX)
        own = {name[len(DIR_PREFIX) :]: n for name, n in counts.items()}
        total = await index.collection_count(ALL_COLLECTION)
        return DirTree.build([r.name for r in self._roots], own, total)

    async def scan(self) -> ScanReport:
        loop = asyncio.get_running_loop()
        started = loop.time()
        ctx, log = self._ctx, self._log
        if self._known is None:
            self._known = await self._load_known()
        known = self._known

        walks = list(await asyncio.gather(*(self._walk(root) for root in self._roots)))
        roots = {w.root.name: w.status for w in walks}
        root_errors = {w.root.name: w.error for w in walks if w.error}
        self._report_failed_dirs(walks)
        plan = await ctx.run_sync(plan_scan, walks, known, cap=self._cap)
        skipped = sum(w.skipped for w in walks)
        if (plan.duplicates or skipped) and (skipped, plan.duplicates) != self._last_skipped:
            log.warning(
                "local scan: skipped %d name(s) that are not valid Unicode or vanished, and "
                "%d file(s) whose names clash once normalized",
                skipped,
                plan.duplicates,
            )
        self._last_skipped = (skipped, plan.duplicates)

        # Files that already failed last time are retried quietly (no warning per rescan).
        self._retrying = {key for key, state in known.items() if state.retry}
        updated: dict[str, FileState] = {}
        tag_errors = await self._read_batches(plan.to_read, plan.covers, updated)
        reread: list[FileEntry] = []
        for batch in chunks(plan.to_touch):
            current = await ctx.index.get_many([e.key for e in batch])
            touched: list[Track] = []
            for entry in batch:
                old = current.get(entry.key)
                if old is None:
                    reread.append(entry)  # the index lost it: read it again
                    continue
                track = touch_track(
                    old, entry, cap=self._cap, folder_cover=entry.dir in plan.covers
                )
                touched.append(track)
                updated[entry.key] = FileState.from_track(track)
            await ctx.index.upsert(touched)
        tag_errors += await self._read_batches(reread, plan.covers, updated)

        final: dict[str, FileState] = {}
        for key in plan.seen:
            final[key] = updated.get(key) or known[key]
        for key in plan.kept:
            final[key] = known[key]
        collections = await ctx.run_sync(build_collections, final)
        await self._write_collections(collections)
        for gone in chunks(plan.removed):
            await ctx.index.delete(list(gone))
        self._known = final
        tree = await ctx.run_sync(build_tree, [r.name for r in self._roots], final)

        added = sum(1 for e in plan.to_read if e.key not in known)
        report = ScanReport(
            ok=True,
            error=None,
            roots=roots,
            root_errors={k: v for k, v in root_errors.items() if v},
            files=len(plan.seen),
            tracks=len(final),
            added=added,
            updated=len(plan.to_read) - added,
            touched=len(plan.to_touch) - len(reread),
            removed=len(plan.removed),
            kept=len(plan.kept),
            tag_errors=tag_errors,
            failed_dirs=sum(len(w.failed_dirs) for w in walks),
            skipped=skipped + plan.duplicates,
            duration_s=loop.time() - started,
            tree=tree,
        )
        changed = report.added + report.updated + report.touched + report.removed
        log.log(
            logging.INFO if changed or self._scans == 0 else logging.DEBUG,
            "local scan: %d tracks (+%d new, %d changed, %d refreshed, -%d removed, "
            "%d kept from unavailable folders, %d tag errors) in %.1f s",
            report.tracks,
            report.added,
            report.updated,
            report.touched,
            report.removed,
            report.kept,
            report.tag_errors,
            report.duration_s,
        )
        self._scans += 1
        return report

    def _report_failed_dirs(self, walks: Sequence[WalkResult]) -> None:
        # Root availability is logged by the provider when it changes; folders that cannot
        # be listed are logged once, not on every rescan.
        failed = {d for w in walks if w.status == "ok" for d in w.failed_dirs}
        new = sorted(failed - self._reported_failures)
        if new:
            self._log.warning(
                "local scan: %d folder(s) could not be listed (their tracks are kept): %s",
                len(new),
                ", ".join(new[:5]) + (" ..." if len(new) > 5 else ""),
            )
        self._reported_failures = failed

    async def _read_batches(
        self,
        entries: Sequence[FileEntry],
        covers: Mapping[str, str],
        updated: dict[str, FileState],
    ) -> int:
        """Read tags for ``entries`` and upsert them about 500 at a time. Returns the
        number of files whose tags could not be read."""
        errors = 0
        for batch in chunks(entries):
            results = await asyncio.gather(*(self._read(e, e.dir in covers) for e in batch))
            await self._ctx.index.upsert([track for track, _, _ in results])
            for track, state, failed in results:
                updated[track.key] = state
                errors += failed
        return errors

    async def _walk(self, root: RootSpec) -> WalkResult:
        try:
            async with self._walk_sem:
                return await self._ctx.run_sync(
                    walk_root,
                    root,
                    timeout=WALK_TIMEOUT_S,
                    follow_symlinks=self._follow_symlinks,
                    artwork_filenames=self._artwork_filenames,
                )
        except TimeoutError:
            return WalkResult(root=root, status="timeout", error="listing timed out")
        except Exception as exc:
            self._log.warning("walking local root %s failed", root.path, exc_info=True)
            return WalkResult(root=root, status="error", error=f"{type(exc).__name__}: {exc}")

    async def _read(self, entry: FileEntry, folder_cover: bool) -> tuple[Track, FileState, bool]:
        """Read one file under the concurrency limit; never raises for a bad file.
        Returns ``(track, state, failed)``."""
        error: str | None = None
        message: str | None = None
        result: tuple[Track, FileState, str | None] | None = None
        try:
            async with self._sem:
                result = await self._ctx.run_sync(
                    read_file_track,
                    entry,
                    timeout=self._tag_timeout_s,
                    cap=self._cap,
                    folder_cover=folder_cover,
                )
        except TimeoutError:
            error, message = "timeout", f"timed out after {self._tag_timeout_s} s"
        except Exception as exc:
            error, message = "error", f"{type(exc).__name__}: {exc}"
        if result is None:
            track = build_track(
                entry, None, cap=self._cap, folder_cover=folder_cover, tag_error=error
            )
            state = FileState.from_track(track)
        else:
            track, state, message = result
        if message is not None:
            self._log.log(
                logging.DEBUG if entry.key in self._retrying else logging.WARNING,
                "local: cannot read the tags of %s: %s",
                entry.path,
                message,
            )
        return track, state, message is not None

    async def _load_known(self) -> dict[str, FileState]:
        """What the index already holds, read in batches so the loop stays responsive."""
        index = self._ctx.index
        keys = sorted(await index.keys())
        known: dict[str, FileState] = {}
        for batch in chunks(keys):
            tracks = await index.get_many(list(batch))
            for key in batch:
                track = tracks.get(key)
                if track is not None:
                    known[key] = FileState.from_track(track)
            await asyncio.sleep(0)
        return known

    async def _write_collections(self, collections: dict[str, list[str]]) -> None:
        index = self._ctx.index
        previous, self._written = self._written, None  # unknown until every write lands
        if previous is None:
            existing = await index.collections()
            stale = [
                n
                for n in existing
                if (n == ALL_COLLECTION or n.startswith(DIR_PREFIX)) and n not in collections
            ]
            changed = list(collections.items())
        else:
            stale = [n for n in previous if n not in collections]
            changed = [(n, keys) for n, keys in collections.items() if previous.get(n) != keys]
        for i, (name, keys) in enumerate(changed):
            await index.set_collection(name, keys)
            if i % 50 == 49:
                await asyncio.sleep(0)
        for name in stale:
            await index.delete_collection(name)
        self._written = collections
