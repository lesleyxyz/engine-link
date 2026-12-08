"""Last known metadata of every track the hub has listed.

Whenever the core puts a track in a GetTracks or SearchTracks response it records the
normalized Track here, with the context it was listed in. GetTrack, Wanted and the resolver
chain answer from this table, so they never call a provider and keep working after a
restart or during a provider outage.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from hub.core.clock import Clock
from hub.core.models import Track
from hub.storage.db import Database

log = logging.getLogger(__name__)

# Rows per transaction (writes) and bound parameters per IN (...) list (reads). A typical
# list (<= 500 tracks) is one transaction; a huge batch commits in steps so it never holds
# the write lock long enough to stall a GetTrack-path write behind it.
_WRITE_CHUNK = 1000
_READ_CHUNK = 500

# Unchanged rows are not rewritten (no WAL churn when the same playlist is listed again);
# a given context still replaces the stored one.
_UPSERT_SQL = (
    "INSERT INTO catalog (ref, provider, data, last_context, updated_at) VALUES (?, ?, ?, ?, ?)"
    " ON CONFLICT (ref) DO UPDATE SET provider = excluded.provider, data = excluded.data,"
    " last_context = coalesce(excluded.last_context, catalog.last_context),"
    " updated_at = excluded.updated_at"
    " WHERE catalog.data IS NOT excluded.data OR catalog.provider IS NOT excluded.provider"
    " OR (excluded.last_context IS NOT NULL AND catalog.last_context IS NOT excluded.last_context)"
)


def _is_utf8(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _decode(ref: str, data: str) -> Track | None:
    try:
        return Track.model_validate_json(data)
    except ValueError as exc:  # pydantic's ValidationError is a ValueError
        log.warning("catalog: skipping malformed row %r (%s)", ref, type(exc).__name__)
        return None


class Catalog:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock

    async def put_many(self, tracks: Sequence[Track], *, context: str | None = None) -> None:
        """Upsert tracks by ref in one transaction. ``context`` (a node ref or
        ``"search:<normalized query>"``) replaces each track's ``last_context`` when given."""
        now = self._clock.time()
        if context is not None and not _is_utf8(context):
            # The context is informational: a lossy copy beats failing the whole put.
            context = context.encode("utf-8", "replace").decode("utf-8")
        # One row per ref, last occurrence wins, first-appearance order kept.
        rows: dict[str, tuple[str, str, str, str | None, float]] = {}
        for track in tracks:
            try:
                ref = track.ref
                if not _is_utf8(ref):
                    raise ValueError("ref is not valid UTF-8")
                data = track.model_dump_json()
            except Exception as exc:
                # One unstorable track (e.g. lone surrogates in a field) must not cost the
                # whole list its catalog entries.
                log.warning(
                    "catalog: skipping track that cannot be stored (%s)", type(exc).__name__
                )
                continue
            rows[ref] = (ref, track.provider, data, context, now)
        batch = list(rows.values())
        for start in range(0, len(batch), _WRITE_CHUNK):
            async with self._db.transaction() as conn:
                await conn.executemany(_UPSERT_SQL, batch[start : start + _WRITE_CHUNK])

    # Refs that are not valid UTF-8 can never have been stored (put_many skips them), so
    # the readers answer "unknown" for them instead of failing on the bind.

    async def get(self, ref: str) -> Track | None:
        if not _is_utf8(ref):
            return None
        row = await self._db.fetchone("SELECT data FROM catalog WHERE ref = ?", (ref,))
        return None if row is None else _decode(ref, row["data"])

    async def get_many(self, refs: Sequence[str]) -> dict[str, Track]:
        """Known tracks among ``refs``; unknown refs are simply absent."""
        wanted = [ref for ref in dict.fromkeys(refs) if _is_utf8(ref)]
        found: dict[str, str] = {}
        for start in range(0, len(wanted), _READ_CHUNK):
            chunk = wanted[start : start + _READ_CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                f"SELECT ref, data FROM catalog WHERE ref IN ({marks})", chunk
            )
            found.update((row["ref"], row["data"]) for row in rows)
        out: dict[str, Track] = {}
        for ref in wanted:
            data = found.get(ref)
            if data is not None and (track := _decode(ref, data)) is not None:
                out[ref] = track
        return out

    async def context_of(self, ref: str) -> str | None:
        if not _is_utf8(ref):
            return None
        value: str | None = await self._db.fetchval(
            "SELECT last_context FROM catalog WHERE ref = ?", (ref,)
        )
        return value
