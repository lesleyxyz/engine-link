"""Wanted: tracks the user tried to load that have no audio yet. Phase 2's work queue.

GetTrack on an unplayable track adds it here with a timestamp and the query or playlist it
came from, then fails fast. The tree shows Wanted as a top-level playlist (newest first).
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from typing import Literal, get_args

from pydantic import BaseModel

from hub.core.clock import Clock
from hub.storage.db import Database

WantedStatus = Literal["wanted", "preparing", "resolved", "failed"]

_STATUSES: frozenset[str] = frozenset(get_args(WantedStatus))

# Re-adding a resolved or failed track makes it wanted again; its note described the old
# outcome, so it is cleared with it. A wanted or preparing entry keeps status and note.
_ADD_SQL = (
    "INSERT INTO wanted (ref, added_at, last_requested_at, request_count, context, status, note)"
    " VALUES (?, ?, ?, 1, ?, 'wanted', NULL)"
    " ON CONFLICT (ref) DO UPDATE SET"
    " last_requested_at = max(wanted.last_requested_at, excluded.last_requested_at),"
    " request_count = wanted.request_count + 1,"
    " context = coalesce(excluded.context, wanted.context),"
    " note = CASE WHEN wanted.status IN ('resolved', 'failed') THEN NULL ELSE wanted.note END,"
    " status = CASE WHEN wanted.status IN ('resolved', 'failed') THEN 'wanted'"
    " ELSE wanted.status END"
    " RETURNING *"
)


class WantedEntry(BaseModel):
    ref: str
    added_at: datetime
    last_requested_at: datetime
    request_count: int
    context: str | None = None
    status: WantedStatus = "wanted"
    note: str | None = None


def _entry(row: sqlite3.Row) -> WantedEntry:
    return WantedEntry(
        ref=row["ref"],
        added_at=datetime.fromtimestamp(row["added_at"], UTC),
        last_requested_at=datetime.fromtimestamp(row["last_requested_at"], UTC),
        request_count=row["request_count"],
        context=row["context"],
        status=row["status"],
        note=row["note"],
    )


def _check_status(status: str) -> None:
    if status not in _STATUSES:
        raise ValueError(f"unknown wanted status: {status!r}")


class WantedList:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock

    async def add(self, ref: str, *, context: str | None) -> WantedEntry:
        """Insert, or bump ``last_requested_at`` and ``request_count`` of an existing entry
        (keeping its original ``added_at``; a non-None ``context`` replaces the old one).
        A ``resolved`` or ``failed`` entry goes back to ``wanted``."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            rows = await conn.execute_fetchall(_ADD_SQL, (ref, now, now, context))
        return _entry(next(iter(rows)))

    async def list(
        self, *, limit: int = 500, status: WantedStatus | None = None
    ) -> list[WantedEntry]:
        """Newest ``last_requested_at`` first."""
        if limit <= 0:
            return []
        where = ""
        params: list[str | int] = []
        if status is not None:
            _check_status(status)
            where = " WHERE status = ?"
            params.append(status)
        rows = await self._db.fetchall(
            f"SELECT * FROM wanted{where}"
            " ORDER BY last_requested_at DESC, added_at DESC, ref LIMIT ?",
            [*params, limit],
        )
        return [_entry(row) for row in rows]

    async def get(self, ref: str) -> WantedEntry | None:
        row = await self._db.fetchone("SELECT * FROM wanted WHERE ref = ?", (ref,))
        return None if row is None else _entry(row)

    async def set_status(self, ref: str, status: WantedStatus, note: str | None = None) -> None:
        _check_status(status)
        await self._db.execute(
            "UPDATE wanted SET status = ?, note = ? WHERE ref = ?", (status, note, ref)
        )

    async def remove(self, ref: str) -> None:
        await self._db.execute("DELETE FROM wanted WHERE ref = ?", (ref,))

    async def count(self) -> int:
        count: int = await self._db.fetchval("SELECT count(*) FROM wanted", default=0)
        return count
