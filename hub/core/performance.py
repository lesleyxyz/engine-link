"""Player write-back: what Engine players analyse and the DJ sets, kept per track and audio.

After loading a track without analysis, a player analyses it and writes back through
``PutEvents`` (``enginedj-eaas`` BACKEND-GUIDE section 4, PROTOCOL sections 11, 15 and
16.6); hub-edge's ``library.Writer`` forwards every write over the bridge (``PUT
/perf/<n>``, ``PUT /analysis/<n>``). This module stores them in the ``performance`` table
and serves them back (``GET /perf/<n>`` and the ``/track`` get_track answer), so the next
load of that audio, on any player and after restarts, gets its beat grid, waveforms, hot
cues, loops and main cue at once, and the analysed BPM/key show on the track's rows.

**Identity.** Every position in these blobs is a sample offset of one decode of one file,
so a row is keyed by the track ref *and* the audio served (``audio_id``):

- ``sha256:<hex>``: a file of the audio cache, by content hash (its locator names it).
- A stream-on-load M4A (``wavstream``) is cut from the stored original: the same AAC
  samples and edit list, byte for byte, in other boxes. When the stream completes, its
  token is aliased (``performance_aliases``) to the ``sha256`` of the file the track is
  linked to, if that file has the stream's format; later loads serve that file, so the
  first load and every later one share one row. Until then (and when the formats differ,
  e.g. a WAV decoded from a FLAC) the stream is its own audio (``fill:<id>``), and a row
  written under it is re-keyed when the alias is made.
- ``file:<hex>``: any other file (owned Local files): a digest of the resolver, path,
  size and mtime. A re-tagged file is other audio as far as this goes: cues are lost
  rather than applied to a file that may have changed.

Cues therefore never apply to different audio; a track whose audio changes (another
encode, an owned file matched later) starts without them.

**Engine DJ's replacement rules** (``library.PerformanceUpdate``, PROTOCOL 15.3): the
beat grid and overview are replaced only when both are non-empty, the RGB overview when
it is non-empty, and quick cues (with the main cue), loops and the active-on-load mask
are always rewritten. Blobs are stored as received, never re-encoded.

**The provisional pair.** The first write after a load is a placeholder: a 120 BPM grid
from sample 0 and empty waveforms (``00000000``, Qt's qCompress of nothing), followed by
a metadata write with a provisional tempo and key (not always 120). The real pair comes
about a second later, sometimes ten, sometimes never. Two deviations from Engine DJ keep
a placeholder from ever replacing real analysis:

- a placeholder overview never replaces a real one (that write's grid and overview are
  ignored; its cues, loops and mask still apply), and a row that only ever had
  placeholders never serves its grid or waveforms (the player then analyses again);
- a BPM/key write is committed only when the last grid write of that audio was real;
  otherwise it waits as ``pending_*`` (never shown) and is dropped by the next real grid
  write, whose own metadata write follows it and commits.

Committed BPM/key overlay the track's rows, filters and browse columns
(``apply_analysis``): the player's analysis wins over every other source (a Beatport
match, ReccoBeats, Spotify, the provider), as Engine DJ's ``COALESCE(bpmAnalyzed, bpm)``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, ClassVar

from hub.core.clock import Clock
from hub.core.engine_values import KEY_COUNT, key_from_index
from hub.core.models import Track
from hub.core.text import sanitize
from hub.storage.db import Database

PLAYER_SOURCE = "player"  # extras["bpm_source"] / ["key_source"] of analysed values
UNKNOWN_AUDIO = "unknown"  # a write for a track no audio was ever handed out for

_READ_CHUNK = 500  # bound parameters per IN (...) list
_SHA_RE = re.compile(r"[0-9a-f]{64}")
_FILL_RE = re.compile(r"[0-9A-Za-z_-]{1,64}")

_COLUMNS = (
    "beat_grid, overview, overview_rgb, quick_cues, loops, active_on_load_loops, complete,"
    " provisional, sample_rate, sample_count, grid_bpm, cues_set, loops_set, main_cue_manual,"
    " bpm, key_index, pending_bpm, pending_key, analysed_at, version, peer, created_at,"
    " updated_at"
)
_UPSERT_SQL = (
    f"INSERT OR REPLACE INTO performance (track_ref, audio_id, {_COLUMNS})"
    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
_LOG_SQL = (
    "INSERT INTO performance_writes (track_ref, audio_id, version, kind, peer, received_at,"
    " beat_grid, overview, overview_rgb, quick_cues, loops, active_on_load_loops, bpm,"
    " key_index, applied) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
_PRUNE_SQL = (
    "DELETE FROM performance_writes WHERE track_ref = ? AND audio_id = ? AND id <="
    " (SELECT id FROM performance_writes WHERE track_ref = ? AND audio_id = ?"
    " ORDER BY id DESC LIMIT 1 OFFSET ?)"
)


def is_placeholder(blob: bytes | None) -> bool:
    """A qCompress blob that declares no data (``00000000``: what players send for
    waveforms not computed yet)."""
    return blob is not None and len(blob) >= 4 and blob[:4] == b"\x00\x00\x00\x00"


def _real(blob: bytes | None) -> bool:
    return bool(blob) and not is_placeholder(blob)


def _positive(value: object) -> float | None:
    """A finite number > 0 (a tempo, a sample rate), else None."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    return number if math.isfinite(number) and number > 0 else None


_bpm = _positive


def _key(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 <= value < KEY_COUNT else None


def _blob(value: object) -> bytes | None:
    return bytes(value) if isinstance(value, bytes | bytearray | memoryview) and value else None


def audio_identity(resolver: str, locator: dict[str, Any], size: int, ext: str) -> str:
    """The ``audio_id`` of a blob token's source (see the module docstring)."""
    sha = locator.get("sha256")
    if isinstance(sha, str) and _SHA_RE.fullmatch(sha.lower()):
        return f"sha256:{sha.lower()}"
    fill = locator.get("fill_id")
    if isinstance(fill, str) and _FILL_RE.fullmatch(fill):
        return f"fill:{fill}"
    canonical = json.dumps(
        {"resolver": resolver, "locator": locator, "size": size, "ext": ext},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    )
    return "file:" + hashlib.sha256(canonical.encode("ascii")).hexdigest()[:32]


# --------------------------------------------------------------------------------------
# Values
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class PerformanceUpdate:
    """One ``TrackPerformanceData`` write: blobs as the player sent them (the edge
    re-encodes cues and loops into Engine's 8-slot blobs, as Engine DJ does) and what the
    edge decoded from them."""

    beat_grid: bytes = b""
    overview: bytes = b""
    overview_rgb: bytes = b""
    quick_cues: bytes = b""
    loops: bytes = b""
    active_on_load_loops: int = 0
    sample_rate: float | None = None
    sample_count: float | None = None
    grid_bpm: float | None = None
    cues_set: int = 0
    loops_set: int = 0
    main_cue_manual: bool = False


@dataclass(frozen=True)
class WriteResult:
    audio_id: str
    version: int
    complete: bool  # the row holds real analysis (grid and waveforms are served)
    applied: str  # "analysis", "placeholder", "kept-analysis" or "cues"


@dataclass(frozen=True)
class AnalysisResult:
    audio_id: str
    version: int
    committed: bool  # False: held as pending (the analysis is still provisional)
    changed: bool  # the committed BPM or key changed


@dataclass(frozen=True)
class PlayerAnalysis:
    """Committed analysed values of a track; either may be missing."""

    bpm: float | None = None
    key_index: int | None = None


@dataclass(frozen=True)
class StoredPerformance:
    """What GetTrack serves for one audio: None fields are not served."""

    audio_id: str
    version: int
    complete: bool
    beat_grid: bytes | None = None
    overview: bytes | None = None
    overview_rgb: bytes | None = None
    quick_cues: bytes | None = None
    loops: bytes | None = None
    active_on_load_loops: int = 0
    bpm: float | None = None
    key_index: int | None = None


def apply_analysis(track: Track, analysis: PlayerAnalysis | None) -> Track:
    """``track`` with the player's committed BPM and key, which win over every other
    value (applied last); ``extras`` name the player as their source."""
    if analysis is None:
        return track
    update: dict[str, Any] = {}
    extras = dict(track.extras)
    if analysis.bpm is not None:
        update["bpm"] = analysis.bpm
        extras["bpm_source"] = PLAYER_SOURCE
    key = key_from_index(analysis.key_index) if analysis.key_index is not None else None
    if key is not None:
        update["key_camelot"] = key.camelot
        update["key_text"] = key.text
        extras["key_source"] = PLAYER_SOURCE
    if not update:
        return track
    update["extras"] = extras
    return track.model_copy(update=update)


# --------------------------------------------------------------------------------------
# The store
# --------------------------------------------------------------------------------------


def _empty_state(now: float) -> dict[str, Any]:
    return {
        "beat_grid": None,
        "overview": None,
        "overview_rgb": None,
        "quick_cues": None,
        "loops": None,
        "active_on_load_loops": 0,
        "complete": 0,
        "provisional": 0,
        "sample_rate": None,
        "sample_count": None,
        "grid_bpm": None,
        "cues_set": 0,
        "loops_set": 0,
        "main_cue_manual": 0,
        "bpm": None,
        "key_index": None,
        "pending_bpm": None,
        "pending_key": None,
        "analysed_at": None,
        "version": 0,
        "peer": None,
        "created_at": now,
        "updated_at": now,
    }


class PerformanceStore:
    """The ``performance`` tables. Every write is one short transaction that commits
    before it returns: the edge's server re-reads the track right after a write."""

    keep_writes: ClassVar[int] = 20  # raw writes kept per track and audio

    def __init__(self, db: Database, clock: Clock, log: logging.Logger) -> None:
        self._db = db
        self._clock = clock
        self._log = log

    # -- identity --------------------------------------------------------------------------

    async def audio_id(self, ref: str, token: str) -> str | None:
        """The audio behind a media token handed out for ``ref``; None when the token is
        unknown or was handed out for another track."""
        alias = await self._db.fetchone(
            "SELECT track_ref, audio_id FROM performance_aliases WHERE token = ?", (token,)
        )
        if alias is not None:
            return str(alias["audio_id"]) if alias["track_ref"] == ref else None
        row = await self._db.fetchone(
            "SELECT track_ref, resolver, locator, size, ext FROM blobs WHERE token = ?", (token,)
        )
        if row is None or row["track_ref"] != ref:
            return None
        try:
            locator = json.loads(row["locator"])
        except ValueError:
            return None
        if not isinstance(locator, dict):
            return None
        return audio_identity(str(row["resolver"]), locator, int(row["size"]), str(row["ext"]))

    async def _target(self, ref: str, token: str | None) -> str:
        """Where a write goes: the audio of ``token`` (the media the writing player got),
        else of the newest token handed out for ``ref``."""
        if token:
            found = await self.audio_id(ref, token)
            if found is not None:
                return found
        latest = await self._db.fetchval(
            "SELECT token FROM blobs WHERE track_ref = ?"
            " ORDER BY max(created_at, last_used_at) DESC LIMIT 1",
            (ref,),
        )
        if isinstance(latest, str):
            found = await self.audio_id(ref, latest)
            if found is not None:
                return found
        self._log.warning("write-back for %s: no audio was handed out for it", ref)
        return UNKNOWN_AUDIO

    async def stream_completed(self, ref: str, stream_resolver: str) -> int:
        """A stream on load of ``ref`` completed: alias its tokens to the file the track
        is linked to now when that file has the stream's format (the M4A's original), and
        move rows written under the stream to it. Returns how many tokens were aliased."""
        link = await self._db.fetchone(
            "SELECT l.sha256, m.ext FROM audio_links AS l"
            " JOIN audio_manifest AS m ON m.sha256 = l.sha256 WHERE l.track_ref = ?",
            (ref,),
        )
        if link is None or not _SHA_RE.fullmatch(str(link["sha256"])):
            return 0
        target = f"sha256:{link['sha256']}"
        rows = await self._db.fetchall(
            "SELECT b.token, b.locator, b.size, b.ext FROM blobs AS b"
            " LEFT JOIN performance_aliases AS a ON a.token = b.token"
            " WHERE b.track_ref = ? AND b.resolver = ? AND a.token IS NULL",
            (ref, stream_resolver),
        )
        aliased = 0
        now = self._clock.time()
        for row in rows:
            if row["ext"] != link["ext"]:
                continue  # e.g. a WAV decoded from the stored FLAC: other samples
            try:
                locator = json.loads(row["locator"])
            except ValueError:
                continue
            if not isinstance(locator, dict):
                continue
            own = audio_identity(stream_resolver, locator, int(row["size"]), str(row["ext"]))
            async with self._db.transaction() as conn:
                await conn.execute(
                    "INSERT OR REPLACE INTO performance_aliases"
                    " (token, track_ref, audio_id, created_at) VALUES (?, ?, ?, ?)",
                    (row["token"], ref, target, now),
                )
                moved = list(
                    await conn.execute_fetchall(
                        "SELECT 1 FROM performance WHERE track_ref = ? AND audio_id = ?",
                        (ref, own),
                    )
                )
                if moved:
                    # Written while the stream ran: newer than anything under the file.
                    await conn.execute(
                        "DELETE FROM performance WHERE track_ref = ? AND audio_id = ?",
                        (ref, target),
                    )
                    await conn.execute(
                        "UPDATE performance SET audio_id = ? WHERE track_ref = ? AND audio_id = ?",
                        (target, ref, own),
                    )
                    await conn.execute(
                        "UPDATE performance_writes SET audio_id = ?"
                        " WHERE track_ref = ? AND audio_id = ?",
                        (target, ref, own),
                    )
            aliased += 1
        if aliased:
            self._log.info("write-back: %s's stream is %s (%d token(s))", ref, target, aliased)
        return aliased

    # -- writes ----------------------------------------------------------------------------

    async def _state(self, conn: Any, ref: str, audio_id: str, now: float) -> dict[str, Any]:
        rows = list(
            await conn.execute_fetchall(
                f"SELECT {_COLUMNS} FROM performance WHERE track_ref = ? AND audio_id = ?",
                (ref, audio_id),
            )
        )
        if not rows:
            return _empty_state(now)
        return {key: rows[0][key] for key in rows[0].keys()}

    async def _save(
        self,
        conn: Any,
        ref: str,
        audio_id: str,
        state: dict[str, Any],
        *,
        kind: str,
        raw: tuple[Any, ...],
        applied: str,
    ) -> None:
        names = [name.strip() for name in _COLUMNS.split(",")]
        await conn.execute(_UPSERT_SQL, (ref, audio_id, *(state[name] for name in names)))
        await conn.execute(
            _LOG_SQL,
            (
                ref,
                audio_id,
                state["version"],
                kind,
                state["peer"],
                state["updated_at"],
                *raw,
                applied,
            ),
        )
        await conn.execute(_PRUNE_SQL, (ref, audio_id, ref, audio_id, self.keep_writes))

    async def write_performance(
        self, ref: str, update: PerformanceUpdate, *, token: str | None, peer: str | None
    ) -> WriteResult:
        """Apply a ``TrackPerformanceData`` write with Engine DJ's rules and the two
        placeholder guards (module docstring)."""
        audio_id = await self._target(ref, token)
        now = self._clock.time()
        grid, overview = update.beat_grid or None, update.overview or None
        rgb = update.overview_rgb or None
        async with self._db.transaction() as conn:
            state = await self._state(conn, ref, audio_id, now)
            applied = "cues"
            if grid and overview:
                placeholder = is_placeholder(overview)
                if placeholder and state["complete"]:
                    applied = "kept-analysis"  # never replace real analysis by a placeholder
                    state["provisional"] = 1
                else:
                    applied = "placeholder" if placeholder else "analysis"
                    state["beat_grid"], state["overview"] = grid, overview
                    state["complete"] = 0 if placeholder else 1
                    state["provisional"] = 1 if placeholder else 0
                    state["sample_rate"] = _positive(update.sample_rate)
                    state["sample_count"] = _positive(update.sample_count)
                    state["grid_bpm"] = _positive(update.grid_bpm)
                    if not placeholder:
                        # The provisional pair's tempo and key: superseded by the
                        # metadata write that follows this one.
                        state["pending_bpm"] = state["pending_key"] = None
            if rgb and not (
                is_placeholder(rgb) and state["complete"] and _real(state["overview_rgb"])
            ):
                state["overview_rgb"] = rgb
            # Always rewritten (eight slots each, as Engine DJ does).
            state["quick_cues"] = update.quick_cues or None
            state["loops"] = update.loops or None
            state["active_on_load_loops"] = int(update.active_on_load_loops)
            state["cues_set"] = max(0, int(update.cues_set))
            state["loops_set"] = max(0, int(update.loops_set))
            state["main_cue_manual"] = 1 if update.main_cue_manual else 0
            state["version"] = int(state["version"]) + 1
            state["peer"] = sanitize(peer, max_len=200) or None
            state["updated_at"] = now
            raw = (
                update.beat_grid or None,
                update.overview or None,
                update.overview_rgb or None,
                update.quick_cues or None,
                update.loops or None,
                int(update.active_on_load_loops),
                None,
                None,
            )
            await self._save(
                conn, ref, audio_id, state, kind="performance", raw=raw, applied=applied
            )
        self._log.debug(
            "write-back: %s (%s) v%d: %s, %d cue(s), %d loop(s)",
            ref,
            audio_id,
            state["version"],
            applied,
            state["cues_set"],
            state["loops_set"],
        )
        return WriteResult(audio_id, int(state["version"]), bool(state["complete"]), applied)

    async def write_analysis(
        self, ref: str, *, bpm: float | None, key: int | None, token: str | None, peer: str | None
    ) -> AnalysisResult:
        """Apply a ``TrackMetadata`` write (tempo when > 0, key when 0..23): committed
        when the audio's last grid write was real analysis, else held as pending."""
        audio_id = await self._target(ref, token)
        now = self._clock.time()
        good_bpm, good_key = _bpm(bpm), _key(key)
        async with self._db.transaction() as conn:
            state = await self._state(conn, ref, audio_id, now)
            before = (state["bpm"], state["key_index"])
            committed = bool(state["complete"]) and not state["provisional"]
            if committed:
                if good_bpm is not None:
                    state["bpm"] = good_bpm
                if good_key is not None:
                    state["key_index"] = good_key
                if good_bpm is not None or good_key is not None:
                    state["analysed_at"] = now
                state["pending_bpm"] = state["pending_key"] = None
                applied = "committed"
            else:
                if good_bpm is not None:
                    state["pending_bpm"] = good_bpm
                if good_key is not None:
                    state["pending_key"] = good_key
                applied = "pending"
            state["version"] = int(state["version"]) + 1
            state["peer"] = sanitize(peer, max_len=200) or None
            state["updated_at"] = now
            raw_key = key if isinstance(key, int) and not isinstance(key, bool) else None
            raw = (None, None, None, None, None, None, _bpm(bpm), raw_key)
            await self._save(conn, ref, audio_id, state, kind="analysis", raw=raw, applied=applied)
        changed = (state["bpm"], state["key_index"]) != before
        self._log.debug(
            "write-back: %s (%s) analysis bpm=%s key=%s: %s", ref, audio_id, bpm, key, applied
        )
        return AnalysisResult(audio_id, int(state["version"]), committed, changed)

    # -- reads -----------------------------------------------------------------------------

    async def read(self, ref: str, *, token: str | None) -> StoredPerformance | None:
        """What a GetTrack of ``token``'s audio serves (without a token: the track's most
        recently written row); None when there is nothing to serve."""
        if token:
            audio_id = await self.audio_id(ref, token)
            if audio_id is None:
                return None
            row = await self._db.fetchone(
                f"SELECT audio_id, {_COLUMNS} FROM performance"
                " WHERE track_ref = ? AND audio_id = ?",
                (ref, audio_id),
            )
        else:
            row = await self._db.fetchone(
                f"SELECT audio_id, {_COLUMNS} FROM performance WHERE track_ref = ?"
                " ORDER BY updated_at DESC LIMIT 1",
                (ref,),
            )
        if row is None:
            return None
        complete = bool(row["complete"]) and _real(row["overview"]) and bool(row["beat_grid"])
        cues = (
            complete or row["cues_set"] > 0 or row["loops_set"] > 0 or bool(row["main_cue_manual"])
        )
        bpm, key = _bpm(row["bpm"]), _key(row["key_index"])
        if not complete and not cues and bpm is None:
            return None
        return StoredPerformance(
            audio_id=str(row["audio_id"]),
            version=int(row["version"]),
            complete=complete,
            beat_grid=_blob(row["beat_grid"]) if complete else None,
            overview=_blob(row["overview"]) if complete else None,
            overview_rgb=_blob(row["overview_rgb"])
            if complete and _real(row["overview_rgb"])
            else None,
            quick_cues=_blob(row["quick_cues"]) if cues else None,
            loops=_blob(row["loops"]) if cues else None,
            active_on_load_loops=int(row["active_on_load_loops"]) if cues else 0,
            bpm=bpm,
            key_index=key,
        )

    async def analysis_for(self, refs: Sequence[str]) -> dict[str, PlayerAnalysis]:
        """The committed analysis among ``refs`` (the newest per track); others absent."""
        wanted = list(dict.fromkeys(refs))
        found: dict[str, tuple[float, PlayerAnalysis]] = {}
        for start in range(0, len(wanted), _READ_CHUNK):
            chunk = wanted[start : start + _READ_CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                "SELECT track_ref, bpm, key_index, analysed_at FROM performance"
                f" WHERE track_ref IN ({marks}) AND analysed_at IS NOT NULL",
                chunk,
            )
            for row in rows:
                analysis = PlayerAnalysis(_bpm(row["bpm"]), _key(row["key_index"]))
                if analysis.bpm is None and analysis.key_index is None:
                    continue
                when = float(row["analysed_at"])
                ref = row["track_ref"]
                if ref not in found or found[ref][0] < when:
                    found[ref] = (when, analysis)
        return {ref: analysis for ref, (_when, analysis) in found.items()}
