"""LocalResolver: audio from the user's own files (entry point
``hub.resolve.local:LocalResolver``).

- Local tracks resolve to their file, with the exact size from a fresh ``stat``.
- Other providers' tracks resolve to an owned file when ``resolve.match_owned_files`` is
  on: first by ISRC, then by first artist + title with durations within 2 s. When either
  duration is unknown only a single, unambiguous candidate is accepted.
- Tracks of the owned-library providers (``OWNED_LIBRARIES``: the Engine DJ library)
  are owned files too: they resolve to ``extras["path"]`` from their provider's index,
  read-only, exactly like Local tracks. With ``match_owned_files`` on, another provider's
  track that has no Local file asks those providers next (``OwnedLibrary.match_owned``,
  strict and version-aware, ``hub/resolve/owned.py``). The source's locator then names
  the library (``"provider"``), which the core shows as its tag ("[BP] ← EN") and uses to
  serve that very file's performance data.
- ``reopen`` refuses a file whose size or mtime changed since GetTrack: Engine was
  promised that exact size.

Everything reads the providers' indexes (``ctx.index_for``) and stats files in a worker
thread; nothing is downloaded, so ``prepare`` is a no-op. Local files win over library
files, and this resolver runs before ``cache`` in the usual order, so an owned file also
wins over a downloaded copy of the same track.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from hub.core.models import Track
from hub.core.text import normalize_for_match
from hub.providers.base import ProviderError, TrackIndexView
from hub.resolve.base import SOURCE_OWNER_KEY, AudioSource, BaseResolver, FileAudioSource

LOCAL_PROVIDER = "local"
# Providers whose tracks are owned files (OwnedLibrary): served like Local tracks, and
# asked for owned matches after Local. Their sources' locators carry OWNER_KEY.
OWNED_LIBRARIES: tuple[str, ...] = ("engine",)
OWNER_KEY = SOURCE_OWNER_KEY
OWNED_MATCH_TIMEOUT_S = 0.8
DURATION_TOLERANCE_MS = 2000
STAT_TIMEOUT_S = 3.0
MAX_ARTISTS_TRIED = 3
# Among equally good owned copies of one recording, prefer lossless.
_FORMAT_RANK = {"flac": 0, "wav": 1, "aiff": 1, "m4a": 2, "mp3": 3, "ogg": 4}
_ORIGINAL_MIX = frozenset({"original mix", "original", "original version"})
_ISRC_SEPARATORS_RE = re.compile(r"[\s\-_.]")


def _normalized_isrc(isrc: str) -> str:
    # Local ISRCs are stored upper-cased without separators; other providers may differ.
    return _ISRC_SEPARATORS_RE.sub("", isrc).upper()


def _normalized_mix(mix: str | None) -> str:
    folded = normalize_for_match(mix)
    return "" if folded in _ORIGINAL_MIX else folded


def _mix_conflict(a: Track, b: Track) -> bool:
    ma, mb = _normalized_mix(a.mix), _normalized_mix(b.mix)
    return bool(ma and mb and ma != mb)


def _usable(candidates: list[Track]) -> list[Track]:
    return [
        c
        for c in candidates
        if c.playable and isinstance(c.extras.get("path"), str) and c.extras["path"]
    ]


def _best(candidates: list[Track], duration_ms: int | None) -> Track:
    def rank(c: Track) -> tuple[Any, ...]:
        gap = (
            abs(c.duration_ms - duration_ms)
            if c.duration_ms is not None and duration_ms is not None
            else DURATION_TOLERANCE_MS + 1
        )
        size = c.extras.get("size")
        return (
            gap,
            _FORMAT_RANK.get(str(c.extras.get("ext")), 9),
            -(size if isinstance(size, int) else 0),
            c.key,
        )

    return min(candidates, key=rank)


class LocalResolver(BaseResolver):
    id = LOCAL_PROVIDER

    async def resolve(self, track: Track) -> AudioSource | None:
        if track.provider == LOCAL_PROVIDER or track.provider in OWNED_LIBRARIES:
            return await self._resolve_local(track)
        if not getattr(self.ctx.config, "match_owned_files", False):
            return None
        index = self.ctx.index_for(LOCAL_PROVIDER)
        if index is not None:
            match = await self.find_match(index, track)
            if match is not None:
                self.ctx.log.debug("%s matched owned file %s", track.ref, match.key)
                return await self._open(match)
        for provider_id in OWNED_LIBRARIES:
            owned = await self._library_match(provider_id, track)
            if owned is not None:
                self.ctx.log.debug("%s matched %s file %s", track.ref, provider_id, owned.key)
                source = await self._open(owned)
                if source is not None:
                    return source
        return None

    async def _library_match(self, provider_id: str, track: Track) -> Track | None:
        """``match_owned`` of a running owned-library provider; None on any trouble."""
        call = self.ctx.call_provider
        if call is None or self.ctx.index_for(provider_id) is None:
            return None

        async def ask(provider: Any) -> Track | None:
            match_owned = getattr(provider, "match_owned", None)
            if not callable(match_owned):
                return None
            found = await match_owned(track)
            return found if isinstance(found, Track) else None

        try:
            found: Track | None = await call(
                provider_id, "owned_match", ask, timeout_s=OWNED_MATCH_TIMEOUT_S
            )
        except (ProviderError, TimeoutError) as exc:
            self.ctx.log.debug("%s: owned match on %s failed: %s", track.ref, provider_id, exc)
            return None
        if found is None or found.provider != provider_id:
            return None
        return found

    async def prepare(self, track: Track) -> None:
        return None  # owned files need no acquisition

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        path = locator.get("path")
        size = locator.get("size")
        if not isinstance(path, str) or not path or not isinstance(size, int):
            return None
        extra = {k: locator[k] for k in ("track_key", OWNER_KEY) if k in locator}
        source = await self._stat(path, extra)
        if source is None:
            return None
        mtime_ns = locator.get("mtime_ns")
        if source.size != size or (mtime_ns is not None and source.mtime_ns != mtime_ns):
            self.ctx.log.warning(
                "%s changed since it was handed to Engine (%d -> %d bytes); refusing it",
                path,
                size,
                source.size,
            )
            return None
        return source

    # -- matching ------------------------------------------------------------------------

    async def find_match(self, index: TrackIndexView, track: Track) -> Track | None:
        """The owned Local track that is the same recording as ``track``, or None."""
        isrc = _normalized_isrc(track.isrc) if track.isrc else ""
        if isrc:
            by_isrc = _usable(await index.find_by_isrc(isrc))
            if by_isrc:
                return _best(by_isrc, track.duration_ms)
        if not track.title or not track.artists:
            return None
        candidates: dict[str, Track] = {}
        # The first artist is the index's match column; other artists only help when the
        # two sources list them in a different order.
        for artist in track.artists[:MAX_ARTISTS_TRIED]:
            for c in await index.find_by_artist_title(artist, track.title):
                candidates.setdefault(c.key, c)
            if candidates:
                break
        usable = _usable(list(candidates.values()))
        if not usable:
            return None
        want = track.duration_ms
        if want is not None:
            close = [
                c
                for c in usable
                if c.duration_ms is not None and abs(c.duration_ms - want) <= DURATION_TOLERANCE_MS
            ]
            if close:
                return _best(close, want)
        # A duration is unknown on one side: only one unambiguous candidate will do.
        if len(usable) != 1:
            return None
        only = usable[0]
        if want is not None and only.duration_ms is not None:
            return None  # both known and too far apart
        if _mix_conflict(track, only):
            return None
        return only

    # -- files ---------------------------------------------------------------------------

    async def _resolve_local(self, track: Track) -> AudioSource | None:
        record = track
        index = self.ctx.index_for(track.provider)
        if index is not None:
            # The index is the source of truth: the file may have moved with its root,
            # changed playability, or left the library since the track was listed.
            current = await index.get(track.key)
            if current is None:
                return None
            record = current
        return await self._open(record)

    async def _open(self, record: Track) -> FileAudioSource | None:
        path = record.extras.get("path")
        if not record.playable or not isinstance(path, str) or not path:
            return None
        extra: dict[str, Any] = {"track_key": record.key}
        if record.provider != LOCAL_PROVIDER:
            extra[OWNER_KEY] = record.provider  # Local locators stay as they always were
        return await self._stat(path, extra)

    async def _stat(self, path: str, extra: dict[str, Any]) -> FileAudioSource | None:
        try:
            source: FileAudioSource | None = await self.ctx.run_sync(
                FileAudioSource.from_path,
                Path(path),
                timeout=STAT_TIMEOUT_S,
                resolver_id=self.id,
                **extra,
            )
        except TimeoutError:
            self.ctx.log.warning("stat of %s timed out", path)
            return None
        return source
