"""BPM and key that a match found for a track: the ``track_metadata`` table.

When the beatportdl resolver matches a Spotify track to Beatport by ISRC (and version,
``hub/resolve/bpmatch.py``), Beatport's BPM and key are recorded for the Spotify track,
before and whether or not anything is downloaded. Rows built later show them
(``apply_metadata``) instead of the provider's estimate (ReccoBeats', Spotify's), with
``extras["bpm_source"]``/``extras["key_source"]`` naming the matched provider. The track
itself, in the catalog, the index and the provider's caches, is left as it is.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from hub.core.clock import Clock
from hub.core.models import Track
from hub.storage.db import Database

_READ_CHUNK = 500  # bound parameters per IN (...) list

# Unchanged rows are not rewritten.
_UPSERT_SQL = (
    "INSERT INTO track_metadata (track_ref, bpm, key_camelot, key_text, source, updated_at)"
    " VALUES (?, ?, ?, ?, ?, ?)"
    " ON CONFLICT (track_ref) DO UPDATE SET bpm = excluded.bpm,"
    " key_camelot = excluded.key_camelot, key_text = excluded.key_text,"
    " source = excluded.source, updated_at = excluded.updated_at"
    " WHERE track_metadata.bpm IS NOT excluded.bpm"
    " OR track_metadata.key_camelot IS NOT excluded.key_camelot"
    " OR track_metadata.key_text IS NOT excluded.key_text"
    " OR track_metadata.source IS NOT excluded.source"
)


@dataclass(frozen=True)
class MatchedMetadata:
    """A match's BPM and key (either may be missing) and the provider it came from."""

    source: str
    bpm: float | None = None
    key_camelot: str | None = None
    key_text: str | None = None

    @classmethod
    def of(cls, match: Track) -> MatchedMetadata | None:
        """``match``'s BPM and key; None when it has neither."""
        bpm = match.bpm if match.bpm is not None and math.isfinite(match.bpm) else None
        if bpm is not None and bpm <= 0:
            bpm = None
        if bpm is None and match.key_camelot is None and match.key_text is None:
            return None
        return cls(match.provider, bpm, match.key_camelot, match.key_text)


def apply_metadata(track: Track, meta: MatchedMetadata | None) -> Track:
    """``track`` with the match's BPM and key, which win over the track's own values (a
    provider's estimate); the sources go into ``extras``."""
    if meta is None:
        return track
    update: dict[str, Any] = {}
    extras = dict(track.extras)
    if meta.bpm is not None:
        update["bpm"] = meta.bpm
        extras["bpm_source"] = meta.source
    if meta.key_camelot is not None or meta.key_text is not None:
        update["key_camelot"] = meta.key_camelot
        update["key_text"] = meta.key_text
        extras["key_source"] = meta.source
    if not update:
        return track
    update["extras"] = extras
    return track.model_copy(update=update)


class TrackMetadata:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock

    async def get_many(self, refs: Sequence[str]) -> dict[str, MatchedMetadata]:
        """The recorded metadata among ``refs``; unknown refs are absent."""
        wanted = list(dict.fromkeys(refs))
        found: dict[str, MatchedMetadata] = {}
        for start in range(0, len(wanted), _READ_CHUNK):
            chunk = wanted[start : start + _READ_CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                "SELECT track_ref, bpm, key_camelot, key_text, source FROM track_metadata"
                f" WHERE track_ref IN ({marks})",
                chunk,
            )
            for row in rows:
                found[row["track_ref"]] = MatchedMetadata(
                    row["source"], row["bpm"], row["key_camelot"], row["key_text"]
                )
        return found

    async def record(self, ref: str, meta: MatchedMetadata) -> bool:
        """Remember ``meta`` for ``ref``; True when that changed anything."""
        result = await self._db.execute(
            _UPSERT_SQL,
            (ref, meta.bpm, meta.key_camelot, meta.key_text, meta.source, self._clock.time()),
        )
        return result.rowcount > 0
