"""Artwork thumbnails for list rows.

Engine takes list artwork as raw image bytes (there is no URL field), so the first
``browse.artwork_rows`` rows of a list carry a small JPEG each. Thumbnails are made once
from the provider's image (centre-cropped square, about 200 px, baseline JPEG) and cached:
an in-memory LRU in front of the ``artwork`` table, keyed ``"<provider>:<artwork key>"``,
for ``cache.ttl_artwork_s`` (30 days). A miss (no image, a failed fetch, an image Pillow
cannot read) is cached as a NULL row for six hours, so a list never refetches it.

``get_many`` answers from the caches at once, fetches the rest concurrently and waits for
them only until its budget runs out; whatever is still running finishes in the background
(single flight per key, at most ``max_concurrent_fetches`` at a time) and lands in the
cache for the next list. ``versions`` tells, without reading image data, which thumbnails
are cached (and since when) and which images are known to be missing, so the core can
hand out artwork ids that change whenever the thumbnail does. ``fetching`` tells a
thumbnail that is still being made ("not yet") from one there is none of, and listeners
(``add_listener``) hear of every fetch that ends, so the core can refresh the lists that
were served without it.
"""

from __future__ import annotations

import asyncio
import functools
import io
import logging
import sqlite3
from collections import OrderedDict
from collections.abc import Callable, Sequence
from typing import Any, ClassVar

from PIL import Image, ImageOps

from hub.config import HubConfig
from hub.core.background import BackgroundTasks, SingleFlight
from hub.core.clock import Clock
from hub.core.models import ArtworkRef
from hub.core.registry import ProviderRegistry
from hub.storage.db import Database

THUMBNAIL_PX = 200
THUMBNAIL_QUALITY = 80
# Decompression-bomb guard, checked from the header before anything is decoded: a 6000 x
# 6000 cover is plenty, and a PNG of that size already needs about 150 MB to decode.
MAX_SOURCE_PIXELS = 36_000_000
NEGATIVE_TTL_S = 6 * 3600.0
# Formats covers come in. Restricting the decoders keeps exotic ones away from untrusted
# bytes.
_FORMATS = ("JPEG", "MPO", "PNG", "WEBP", "GIF", "BMP", "TIFF")
_READ_CHUNK = 500  # keys per IN (...) list
_GC_BATCH = 2000  # rows deleted per statement

_UPSERT_SQL = (
    "INSERT INTO artwork (key, data, created_at, expires_at) VALUES (?, ?, ?, ?)"
    " ON CONFLICT (key) DO UPDATE SET data = excluded.data,"
    " created_at = excluded.created_at, expires_at = excluded.expires_at"
)


def artwork_key(ref: ArtworkRef) -> str:
    """Cache key of an image: ``"<provider>:<artwork key>"``."""
    return f"{ref.provider}:{ref.key}"


def _version(created_at: float) -> str:
    """A cached thumbnail's version: when it was made, in hex milliseconds."""
    return format(max(0, int(created_at * 1000)), "x")


def _is_utf8(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


_formats: tuple[str, ...] | None = None


def _decoders() -> tuple[str, ...]:
    """``_FORMATS`` this Pillow build can open. Pillow registers only a few plugins up
    front, and ``Image.open(formats=...)`` fails on one it has not registered."""
    global _formats
    if _formats is None:
        Image.init()
        _formats = tuple(f for f in _FORMATS if f in Image.OPEN)
    return _formats


def _flatten(img: Image.Image) -> Image.Image:
    """RGB without alpha: transparent areas become white (a plain convert turns them
    black or leaves garbage behind)."""
    has_alpha = img.mode in ("RGBA", "LA", "PA", "RGBa", "La") or (
        img.mode == "P" and "transparency" in img.info
    )
    if has_alpha:
        rgba = img.convert("RGBA")
        canvas = Image.new("RGB", rgba.size, (255, 255, 255))
        canvas.paste(rgba, mask=rgba.getchannel("A"))
        return canvas
    return img if img.mode == "RGB" else img.convert("RGB")


def make_thumbnail(
    data: bytes, size_px: int = THUMBNAIL_PX, quality: int = THUMBNAIL_QUALITY
) -> bytes | None:
    """A square baseline JPEG of at most ``size_px`` pixels per side, centre-cropped from
    ``data`` (any common image format), or None when the bytes are not a usable image.

    Applies the EXIF orientation, converts to RGB (alpha onto white, CMYK and palettes
    converted) and never upscales. Blocking: run it in a thread.
    """
    if not data or size_px <= 0:
        return None
    try:
        with Image.open(io.BytesIO(data), formats=_decoders()) as img:
            width, height = img.size
            if width <= 0 or height <= 0 or width * height > MAX_SOURCE_PIXELS:
                return None
            # JPEG only: decode at a reduced scale that still covers size_px per side.
            img.draft("RGB", (size_px, size_px))
            oriented = ImageOps.exif_transpose(img)
        rgb = _flatten(oriented)
        w, h = rgb.size
        side = min(w, h)
        left, top = (w - side) // 2, (h - side) // 2
        square = rgb.crop((left, top, left + side, top + side))
        target = min(size_px, side)
        if target != side:
            square = square.resize((target, target), Image.Resampling.LANCZOS)
        out = io.BytesIO()
        square.save(out, format="JPEG", quality=quality, optimize=True, progressive=False)
        return out.getvalue()
    except Exception:
        # Garbage, truncated or hostile bytes, a bomb Pillow refused, an unsupported mode:
        # every failure means "no thumbnail".
        return None


class ArtworkService:
    # Tunables; class attributes so the constructor keeps its documented signature.
    fetch_timeout_s: ClassVar[float] = 10.0  # one provider artwork() call
    thumbnail_timeout_s: ClassVar[float] = 10.0  # one make_thumbnail() run
    max_concurrent_fetches: ClassVar[int] = 6
    negative_ttl_s: ClassVar[float] = NEGATIVE_TTL_S
    memory_bytes: ClassVar[int] = 32 * 1024 * 1024
    thumbnail_px: ClassVar[int] = THUMBNAIL_PX
    thumbnail_quality: ClassVar[int] = THUMBNAIL_QUALITY

    def __init__(
        self,
        *,
        db: Database,
        registry: ProviderRegistry,
        background: BackgroundTasks,
        clock: Clock,
        log: logging.Logger,
        config: HubConfig,
    ) -> None:
        self._db = db
        self._registry = registry
        self._background = background
        self._clock = clock
        self._log = log
        self._ttl_s = max(0.0, float(config.cache.ttl_artwork_s))
        self._memory_items = max(0, config.cache.memory_items)
        # key -> (thumbnail, expires_at)
        self._mem: OrderedDict[str, tuple[bytes, float]] = OrderedDict()
        self._mem_size = 0
        self._flight = SingleFlight()
        self._slots = asyncio.Semaphore(max(1, self.max_concurrent_fetches))
        self._adopted: set[asyncio.Task[Any]] = set()
        self._listeners: list[Callable[[str, bool], None]] = []

    def add_listener(self, callback: Callable[[str, bool], None]) -> None:
        """``callback(artwork_key, made)`` runs (synchronously, must not block) whenever a
        fetch ends: ``made`` when it produced a thumbnail, else it was cached as a miss."""
        self._listeners.append(callback)

    def fetching(self, ref: ArtworkRef) -> bool:
        """A fetch of ``ref``'s thumbnail is under way: it is not there *yet*."""
        return self._flight.in_flight(artwork_key(ref))

    # -- memory LRU ----------------------------------------------------------------------

    def _mem_get(self, key: str) -> bytes | None:
        item = self._mem.get(key)
        if item is None:
            return None
        if item[1] <= self._clock.time():
            self._mem_drop(key)
            return None
        self._mem.move_to_end(key)
        return item[0]

    def _mem_drop(self, key: str) -> None:
        item = self._mem.pop(key, None)
        if item is not None:
            self._mem_size -= len(item[0])

    def _remember(self, key: str, data: bytes, expires_at: float) -> None:
        if self._memory_items <= 0 or len(data) > self.memory_bytes:
            return
        self._mem_drop(key)
        self._mem[key] = (data, expires_at)
        self._mem_size += len(data)
        while self._mem and (
            len(self._mem) > self._memory_items or self._mem_size > self.memory_bytes
        ):
            _old, (old_data, _exp) = self._mem.popitem(last=False)
            self._mem_size -= len(old_data)

    # -- reads ---------------------------------------------------------------------------

    async def get_cached(self, ref: ArtworkRef) -> bytes | None:
        """The cached thumbnail, or None (not cached, expired, or a cached miss). Never
        fetches anything."""
        key = artwork_key(ref)
        data = self._mem_get(key)
        if data is not None:
            return data
        rows = await self._rows([key])
        row = rows.get(key)
        if row is None or row["data"] is None or row["expires_at"] <= self._clock.time():
            return None
        data = bytes(row["data"])
        self._remember(key, data, float(row["expires_at"]))
        return data

    async def versions(self, refs: Sequence[ArtworkRef | None]) -> dict[str, str | None]:
        """What the cache knows about ``refs``, keyed by ``artwork_key``, without reading
        any image data: a version string for a cached thumbnail (it changes whenever the
        thumbnail is made again), None for a cached miss (no usable image). Refs the cache
        knows nothing about (or only expired rows) are absent. Never fetches anything."""
        keys = list(dict.fromkeys(artwork_key(ref) for ref in refs if ref is not None))
        usable = [key for key in keys if _is_utf8(key)]
        now = self._clock.time()
        out: dict[str, str | None] = {}
        try:
            for start in range(0, len(usable), _READ_CHUNK):
                chunk = usable[start : start + _READ_CHUNK]
                rows = await self._db.fetchall(
                    "SELECT key, created_at, expires_at, data IS NULL AS missing FROM artwork"
                    f" WHERE key IN ({','.join('?' * len(chunk))})",
                    chunk,
                )
                for row in rows:
                    if row["expires_at"] > now:
                        out[row["key"]] = None if row["missing"] else _version(row["created_at"])
        except (sqlite3.Error, ValueError, RuntimeError) as exc:
            self._log.warning("artwork cache read failed (%s); versions unknown", exc)
        return out

    async def _rows(self, keys: list[str]) -> dict[str, sqlite3.Row]:
        found: dict[str, sqlite3.Row] = {}
        usable = [key for key in keys if _is_utf8(key)]
        try:
            for start in range(0, len(usable), _READ_CHUNK):
                chunk = usable[start : start + _READ_CHUNK]
                rows = await self._db.fetchall(
                    "SELECT key, data, expires_at FROM artwork"
                    f" WHERE key IN ({','.join('?' * len(chunk))})",
                    chunk,
                )
                found.update((row["key"], row) for row in rows)
        except (sqlite3.Error, ValueError, RuntimeError) as exc:
            self._log.warning("artwork cache read failed (%s); treating as misses", exc)
        return found

    async def get_many(
        self, refs: Sequence[ArtworkRef | None], *, budget_s: float | None
    ) -> dict[str, bytes]:
        """Thumbnails for ``refs`` keyed by ``artwork_key``; refs without one are absent.

        Cached thumbnails come first; missing ones are fetched concurrently, waiting at
        most ``budget_s`` (None: until they finish). Cached misses are not refetched.
        """
        loop = asyncio.get_running_loop()
        deadline = None if budget_s is None else loop.time() + max(0.0, budget_s)
        out: dict[str, bytes] = {}
        wanted: dict[str, ArtworkRef] = {}
        for ref in refs:
            if ref is None:
                continue
            key = artwork_key(ref)
            if key in out or key in wanted:
                continue
            data = self._mem_get(key)
            if data is not None:
                out[key] = data
            else:
                wanted[key] = ref
        if not wanted:
            return out
        rows = await self._rows(list(wanted))
        now = self._clock.time()
        missing: list[tuple[str, ArtworkRef]] = []
        for key, ref in wanted.items():
            row = rows.get(key)
            if row is not None and row["expires_at"] > now:
                if row["data"] is not None:
                    data = bytes(row["data"])
                    self._remember(key, data, float(row["expires_at"]))
                    out[key] = data
                continue  # a cached miss: not refetched
            missing.append((key, ref))
        if not missing:
            return out
        tasks = {
            key: self._flight.task(key, functools.partial(self._fetch, key, ref))
            for key, ref in missing
        }
        timeout = None if deadline is None else max(0.0, deadline - loop.time())
        try:
            await asyncio.wait(set(tasks.values()), timeout=timeout)
        except asyncio.CancelledError:
            self._adopt(list(tasks.values()))
            raise
        late: list[asyncio.Task[Any]] = []
        for key, task in tasks.items():
            if not task.done():
                late.append(task)
            elif not task.cancelled() and task.exception() is None:
                data = task.result()
                if data:
                    out[key] = data
        self._adopt(late)
        return out

    # -- fetching ------------------------------------------------------------------------

    async def _fetch(self, key: str, ref: ArtworkRef) -> bytes | None:
        async with self._slots:
            try:
                raw = await self._registry.artwork(
                    ref.provider, ref, timeout_s=self.fetch_timeout_s
                )
            except Exception:
                # The registry maps provider failures to None; anything else is a bug, but
                # it still must not make every list refetch this image.
                self._log.exception("artwork %s: fetch failed", key)
                raw = None
            thumb: bytes | None = None
            if raw:
                try:
                    thumb = await asyncio.wait_for(
                        asyncio.to_thread(
                            make_thumbnail, raw, self.thumbnail_px, self.thumbnail_quality
                        ),
                        timeout=self.thumbnail_timeout_s,
                    )
                except TimeoutError:
                    self._log.warning("artwork %s: thumbnail took too long; skipped", key)
                if thumb is None:
                    self._log.debug("artwork %s: not a usable image (%d bytes)", key, len(raw))
        await self._store(key, thumb)
        for listener in list(self._listeners):
            try:
                listener(key, thumb is not None)
            except Exception:
                self._log.exception("artwork listener %r failed for %s", listener, key)
        return thumb

    async def _store(self, key: str, thumb: bytes | None) -> None:
        now = self._clock.time()
        expires_at = now + (self._ttl_s if thumb else self.negative_ttl_s)
        if thumb:
            self._remember(key, thumb, expires_at)
        if not _is_utf8(key):
            return
        try:
            await self._db.execute(_UPSERT_SQL, (key, thumb, now, expires_at))
        except (sqlite3.Error, ValueError, RuntimeError) as exc:
            self._log.warning("artwork %s: could not cache it (%s)", key, exc)

    def _adopt(self, tasks: list[asyncio.Task[Any]]) -> None:
        """Hand fetches that outlive their list call to one background watcher, so
        ``BackgroundTasks.wait_idle()`` covers them and ``close()`` cancels them."""
        fresh = [task for task in tasks if not task.done() and task not in self._adopted]
        if not fresh:
            return
        for task in fresh:
            self._adopted.add(task)
            task.add_done_callback(self._adopted.discard)
        watcher = self._background.spawn(self._watch(fresh), name=f"artwork x{len(fresh)}")

        def cancel_if_cancelled(w: asyncio.Task[Any]) -> None:
            if w.cancelled():
                for task in fresh:
                    task.cancel()

        watcher.add_done_callback(cancel_if_cancelled)

    @staticmethod
    async def _watch(tasks: list[asyncio.Task[Any]]) -> None:
        try:
            await asyncio.wait(tasks)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            raise

    async def wait_idle(self, timeout: float | None = None) -> None:
        """Wait until no fetch started by ``get_many`` is still running. For tests."""
        async with asyncio.timeout(timeout):
            while self._adopted:
                await asyncio.wait(list(self._adopted))

    # -- maintenance ---------------------------------------------------------------------

    async def gc(self) -> int:
        """Delete expired rows (thumbnails and cached misses); returns how many."""
        now = self._clock.time()
        deleted = 0
        while True:
            result = await self._db.execute(
                "DELETE FROM artwork WHERE key IN"
                " (SELECT key FROM artwork WHERE expires_at <= ? LIMIT ?)",
                (now, _GC_BATCH),
            )
            count = max(0, result.rowcount)
            deleted += count
            if count < _GC_BATCH:
                break
        for key in [k for k, (_data, exp) in self._mem.items() if exp <= now]:
            self._mem_drop(key)
        return deleted
