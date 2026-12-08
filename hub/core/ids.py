"""Stable wire ids for tracks and nodes.

A track's canonical reference is ``"{provider}:{key}"``, a node's ``"{provider}/{key}"``
(see ``core/models.py``). Engine only ever sees *wire ids*: decimal strings allocated once
from the ``wire_ids`` table's AUTOINCREMENT sequence, never reused, never derived from list
positions or from hashes that could collide. Every proto id field is a ``string``, so the
decimal form works whether Engine treats ids as strings or parses them as integers.

The whole mapping is mirrored in memory (loaded at startup) so list responses with 500
rows cost no database reads; new refs are allocated in one transaction per batch.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Literal, cast, get_args

import aiosqlite

from hub.core.clock import Clock
from hub.storage.db import Database

WireKind = Literal["track", "node"]

_KINDS: frozenset[str] = frozenset(get_args(WireKind))
_MAX_SQLITE_INT = 2**63 - 1
_MAX_ID_DIGITS = len(str(_MAX_SQLITE_INT))
# Bound parameters per statement, well under SQLite's limit on every supported build.
_CHUNK = 500


def _parse_wire_id(wire_id: object) -> int | None:
    """The integer behind a canonical wire id, or None.

    Engine input is untrusted: only plain ASCII decimal strings without a sign, spaces or
    leading zeros (exactly what ``str(int)`` produces for a positive id) that fit SQLite's
    INTEGER are accepted. ``"²"``, ``"٣"``, ``"1e3"``, ``" 12"``, ``"-1"``, ``"007"`` all fail.
    """
    if not isinstance(wire_id, str) or not 0 < len(wire_id) <= _MAX_ID_DIGITS:
        return None
    if not (wire_id.isascii() and wire_id.isdigit()) or wire_id[0] == "0":
        return None
    value = int(wire_id)
    return value if value <= _MAX_SQLITE_INT else None


def _check_kind(kind: str) -> WireKind:
    if kind not in _KINDS:
        raise ValueError(f"unknown wire id kind: {kind!r}")
    return cast(WireKind, kind)


class IdRegistry:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock
        self._by_ref: dict[WireKind, dict[str, str]] = {"track": {}, "node": {}}
        self._by_id: dict[str, tuple[WireKind, str]] = {}
        # Serializes allocation, so two callers missing the same ref cannot both insert it
        # (the UNIQUE constraint would catch it anyway; this keeps memory consistent).
        self._alloc_lock = asyncio.Lock()

    def _remember(self, wire_id: str, kind: WireKind, ref: str) -> None:
        self._by_ref[kind][ref] = wire_id
        self._by_id[wire_id] = (kind, ref)

    async def load(self) -> None:
        """Warm the in-memory maps from ``wire_ids``. Call once at startup, before serving."""
        rows = await self._db.fetchall("SELECT id, kind, ref FROM wire_ids")
        for row in rows:
            kind = row["kind"]
            if kind in _KINDS:
                self._remember(str(row["id"]), kind, row["ref"])

    async def wire_ids(self, kind: WireKind, refs: Sequence[str]) -> list[str]:
        """Wire ids for ``refs`` (same order, duplicates allowed), allocating missing ones
        in a single transaction. Concurrent callers never get two ids for one ref."""
        known = self._by_ref[_check_kind(kind)]
        missing = [ref for ref in dict.fromkeys(refs) if ref not in known]
        if missing:
            async with self._alloc_lock:
                # Another caller may have allocated some of them while we waited.
                missing = [ref for ref in missing if ref not in known]
                if missing:
                    await self._allocate(kind, missing)
        return [known[ref] for ref in refs]

    async def _allocate(self, kind: WireKind, refs: list[str]) -> None:
        for ref in refs:
            if not isinstance(ref, str):
                raise TypeError(f"refs must be strings, got {type(ref).__name__}")
            try:
                ref.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError(f"ref is not valid UTF-8 text: {ref!r}") from None
        now = self._clock.time()
        found: dict[str, int] = {}
        async with self._db.transaction() as conn:
            # Refs already in the table (memory not loaded, another registry on the same
            # file) are looked up first: AUTOINCREMENT burns a sequence value even for an
            # INSERT OR IGNORE that ends up ignored.
            await self._select_ids(conn, kind, refs, found)
            new = [ref for ref in refs if ref not in found]
            if new:
                # Inserting in order gives a batch ascending ids in first-appearance order.
                await conn.executemany(
                    "INSERT OR IGNORE INTO wire_ids (kind, ref, created_at) VALUES (?, ?, ?)",
                    [(kind, ref, now) for ref in new],
                )
                await self._select_ids(conn, kind, new, found)
        # Only after COMMIT: a rolled-back batch must not leave ids in memory.
        for ref, wire_id in found.items():
            self._remember(str(wire_id), kind, ref)

    @staticmethod
    async def _select_ids(
        conn: aiosqlite.Connection, kind: WireKind, refs: list[str], found: dict[str, int]
    ) -> None:
        for start in range(0, len(refs), _CHUNK):
            chunk = refs[start : start + _CHUNK]
            rows = await conn.execute_fetchall(
                f"SELECT id, ref FROM wire_ids WHERE kind = ? AND ref IN ({','.join('?' * len(chunk))})",
                (kind, *chunk),
            )
            found.update((row["ref"], row["id"]) for row in rows)

    async def track_id(self, ref: str) -> str:
        known = self._by_ref["track"].get(ref)
        if known is not None:
            return known
        return (await self.wire_ids("track", [ref]))[0]

    async def node_id(self, ref: str) -> str:
        known = self._by_ref["node"].get(ref)
        if known is not None:
            return known
        return (await self.wire_ids("node", [ref]))[0]

    async def resolve(self, wire_id: str) -> tuple[WireKind, str] | None:
        """``(kind, ref)`` for a wire id, or None if it was never allocated (including
        any string that is not a decimal id)."""
        number = _parse_wire_id(wire_id)
        if number is None:
            return None
        hit = self._by_id.get(wire_id)
        if hit is not None:
            return hit
        row = await self._db.fetchone("SELECT kind, ref FROM wire_ids WHERE id = ?", (number,))
        if row is None or row["kind"] not in _KINDS:
            return None
        kind = cast(WireKind, row["kind"])
        self._remember(wire_id, kind, row["ref"])
        return kind, row["ref"]

    def peek(self, kind: WireKind, ref: str) -> str | None:
        """The wire id of ``ref`` if already allocated, without allocating. In-memory only."""
        return self._by_ref[_check_kind(kind)].get(ref)
