"""Search History: one playlist per recent query, newest first, holding merged results.

Each SearchTracks call records its query and merged result refs here; late provider
results update the same entry. The tree shows the last ``keep`` (50) entries under the
top-level *Search History* folder; each is the node ``"hub/search-history/<query_norm>"``.
"""

from __future__ import annotations

import builtins
import json
import logging
import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import aiosqlite
from pydantic import BaseModel, Field

from hub.core.clock import Clock
from hub.storage.db import Database

log = logging.getLogger(__name__)

_CHUNK = 500  # bound parameters per IN (...) list
# Newest first. A re-recorded query gets a fresh id, so equal timestamps (a coarse clock,
# a fake one in tests) still order entries by recency.
_ORDER = "ORDER BY updated_at DESC, id DESC"


class HistoryEntry(BaseModel):
    id: int
    query_norm: str
    query_text: str
    track_refs: list[str] = Field(default_factory=list)
    provider_states: dict[str, str] = Field(default_factory=dict)  # provider -> CallState
    created_at: datetime
    updated_at: datetime


def _json_list(raw: str | None, query_norm: str) -> list[str]:
    try:
        value = json.loads(raw or "[]")
    except ValueError:
        value = None
    if not isinstance(value, list):
        log.warning("search history %r: malformed track_refs, treating as empty", query_norm)
        return []
    return [v for v in value if isinstance(v, str)]


def _json_dict(raw: str | None, query_norm: str) -> dict[str, str]:
    try:
        value = json.loads(raw or "{}")
    except ValueError:
        value = None
    if not isinstance(value, dict):
        log.warning("search history %r: malformed provider_states, treating as empty", query_norm)
        return {}
    return {str(k): str(v) for k, v in value.items()}


def _entry(row: sqlite3.Row) -> HistoryEntry:
    query_norm = row["query_norm"]
    return HistoryEntry(
        id=row["id"],
        query_norm=query_norm,
        query_text=row["query_text"],
        track_refs=_json_list(row["track_refs"], query_norm),
        provider_states=_json_dict(row["provider_states"], query_norm),
        created_at=datetime.fromtimestamp(row["created_at"], UTC),
        updated_at=datetime.fromtimestamp(row["updated_at"], UTC),
    )


async def _exec(conn: aiosqlite.Connection, sql: str, params: Sequence[Any] = ()) -> None:
    cursor = await conn.execute(sql, params)
    await cursor.close()


def _dump(value: Any) -> str:
    # ASCII escapes keep refs with lone surrogates storable as UTF-8 text.
    return json.dumps(value, separators=(",", ":"))


class SearchHistory:
    def __init__(self, db: Database, clock: Clock, *, keep: int = 50) -> None:
        self._db = db
        self._clock = clock
        self._keep = max(1, keep)

    async def record(
        self,
        query_text: str,
        query_norm: str,
        track_refs: Sequence[str],
        provider_states: dict[str, str],
        *,
        coalesce_window_s: float = 0.0,
    ) -> HistoryEntry:
        """Upsert the entry for ``query_norm`` and make it the newest.

        Coalescing: if the newest existing entry was updated less than
        ``coalesce_window_s`` ago and one normalized query is a prefix of the other
        ("daf" vs "daft"), that entry is replaced (deleted) by this one, so typing does
        not fill the history with fragments. Trims to the newest ``keep`` entries.
        Returns the stored entry.
        """
        now = self._clock.time()
        refs_json = _dump(list(track_refs))
        states_json = _dump(dict(provider_states))
        async with self._db.transaction() as conn:
            newest_rows = await conn.execute_fetchall(
                f"SELECT id, query_norm, updated_at FROM search_history {_ORDER} LIMIT 1"
            )
            newest = next(iter(newest_rows), None)
            updated_at = now
            if newest is not None:
                # Never older than the current newest: "make it the newest" must hold even
                # if the wall clock stepped back.
                updated_at = max(now, newest["updated_at"])
                other = newest["query_norm"]
                if (
                    coalesce_window_s > 0
                    and query_norm  # "" is a prefix of everything
                    and other
                    and other != query_norm
                    and now - newest["updated_at"] < coalesce_window_s
                    and (query_norm.startswith(other) or other.startswith(query_norm))
                ):
                    await _exec(conn, "DELETE FROM search_history WHERE id = ?", (newest["id"],))
            existing_rows = await conn.execute_fetchall(
                "SELECT id, created_at FROM search_history WHERE query_norm = ?", (query_norm,)
            )
            existing = next(iter(existing_rows), None)
            created_at = now
            if existing is not None:
                created_at = existing["created_at"]
                # Re-inserted rather than updated, so the entry gets the highest id.
                await _exec(conn, "DELETE FROM search_history WHERE id = ?", (existing["id"],))
            inserted = await conn.execute_fetchall(
                "INSERT INTO search_history (query_norm, query_text, track_refs,"
                " provider_states, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)"
                " RETURNING *",
                (query_norm, query_text, refs_json, states_json, created_at, updated_at),
            )
            row = next(iter(inserted))
            await _exec(
                conn,
                "DELETE FROM search_history WHERE id NOT IN"
                f" (SELECT id FROM search_history {_ORDER} LIMIT ?)",
                (self._keep,),
            )
        return _entry(row)

    async def update_results(
        self, query_norm: str, track_refs: Sequence[str], provider_states: dict[str, str]
    ) -> HistoryEntry | None:
        """Replace an entry's results (late providers) without changing its position.
        None if the entry no longer exists (trimmed or coalesced away)."""
        async with self._db.transaction() as conn:
            rows = await conn.execute_fetchall(
                "UPDATE search_history SET track_refs = ?, provider_states = ?"
                " WHERE query_norm = ? RETURNING *",
                (_dump(list(track_refs)), _dump(dict(provider_states)), query_norm),
            )
        row = next(iter(rows), None)
        return None if row is None else _entry(row)

    async def list(self) -> list[HistoryEntry]:
        """All kept entries, newest first."""
        rows = await self._db.fetchall(
            f"SELECT * FROM search_history {_ORDER} LIMIT ?", (self._keep,)
        )
        return [_entry(row) for row in rows]

    async def get(self, query_norm: str) -> HistoryEntry | None:
        row = await self._db.fetchone(
            "SELECT * FROM search_history WHERE query_norm = ?", (query_norm,)
        )
        return None if row is None else _entry(row)

    # builtins.list: inside this class body ``list`` is the method above (for type checkers).
    async def removed_since(self, query_norms: Sequence[str]) -> builtins.list[str]:
        """Which of ``query_norms`` no longer exist (for tree change detection)."""
        wanted = builtins.list(dict.fromkeys(query_norms))
        present: set[str] = set()
        for start in range(0, len(wanted), _CHUNK):
            chunk = wanted[start : start + _CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                f"SELECT query_norm FROM search_history WHERE query_norm IN ({marks})", chunk
            )
            present.update(row[0] for row in rows)
        return [q for q in wanted if q not in present]
