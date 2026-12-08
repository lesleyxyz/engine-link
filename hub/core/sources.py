"""Where each track's audio comes from: the ``track_sources`` table.

The comment column shows it ("[SP] ← YT", ``display.format_source``). The core records the
resolver that made a track playable: the one whose ``prepare()`` acquired it (from the
prepare loop's outcome, stream on load included), or the one a GetTrack found it with
(``local`` for an owned file of the same recording). ``cache`` is no source: it serves
what another resolver acquired, which the audio link names (``audio_links.via``).
"""

from __future__ import annotations

from collections.abc import Sequence

from hub.core.clock import Clock
from hub.storage.db import Database

_READ_CHUNK = 500  # bound parameters per IN (...) list

# Unchanged rows are not rewritten.
_UPSERT_SQL = (
    "INSERT INTO track_sources (track_ref, resolver, updated_at) VALUES (?, ?, ?)"
    " ON CONFLICT (track_ref) DO UPDATE SET resolver = excluded.resolver,"
    " updated_at = excluded.updated_at WHERE track_sources.resolver IS NOT excluded.resolver"
)


class TrackSources:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock

    async def get(self, ref: str) -> str | None:
        """The resolver ``ref``'s audio came from, or None when it is not known."""
        value = await self._db.fetchval(
            "SELECT resolver FROM track_sources WHERE track_ref = ?", (ref,)
        )
        return value if isinstance(value, str) else None

    async def get_many(self, refs: Sequence[str]) -> dict[str, str]:
        """The known sources among ``refs``; unknown refs are absent."""
        wanted = list(dict.fromkeys(refs))
        found: dict[str, str] = {}
        for start in range(0, len(wanted), _READ_CHUNK):
            chunk = wanted[start : start + _READ_CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                f"SELECT track_ref, resolver FROM track_sources WHERE track_ref IN ({marks})",
                chunk,
            )
            found.update((row["track_ref"], row["resolver"]) for row in rows)
        return found

    async def record(self, ref: str, resolver: str) -> bool:
        """Remember that ``ref``'s audio came from ``resolver``; True when that changed."""
        result = await self._db.execute(_UPSERT_SQL, (ref, resolver, self._clock.time()))
        return result.rowcount > 0

    async def linked_via(self, ref: str) -> str | None:
        """The resolver the audio cache's link for ``ref`` names (``audio_links.via``)."""
        value = await self._db.fetchval("SELECT via FROM audio_links WHERE track_ref = ?", (ref,))
        return value if isinstance(value, str) else None
