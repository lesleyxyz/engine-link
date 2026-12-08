"""The party's tables (migration ``0008_party.sql``): parties, guests, requests, supporters.

Every SQL statement of party mode lives here; ``service.PartyService`` holds the rules and
calls these with values it has already checked. Times are epoch seconds from the clock.

- A party (``party_sessions``) is current while ``ended_at`` is NULL; ``start_session``
  ends the current one and opens the next in one transaction.
- A guest (``party_guests``) belongs to one party; its id is the SHA-256 of its cookie
  token (the service hashes; the token never reaches the database).
- A request (``party_requests``) is one song of one party (``UNIQUE (session_id,
  track_ref)``), with the track as it was requested (Track JSON). Its supporters
  (``party_supporters``) are its votes: the guests who requested it (``kind 'request'``,
  with their message) and those who upvoted it (``'vote'``).

Reads return frozen rows; ``requests()`` reads every request of a party with its
supporters in two queries, which the service caches between changes.
"""

from __future__ import annotations

import functools
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Literal

import aiosqlite
from pydantic import ValidationError

from hub.core.clock import Clock
from hub.core.models import Track, split_track_ref
from hub.party.models import RequestStatus
from hub.storage.db import Database

SupportKind = Literal["request", "vote"]

_SUPPORTERS_SQL = (
    "SELECT s.request_id, s.guest_id, s.kind, s.message, s.created_at, g.name, g.blocked"
    " FROM party_supporters s"
    " JOIN party_requests r ON r.id = s.request_id"
    " JOIN party_guests g ON g.id = s.guest_id"
)
_GUEST_SUMMARY_SQL = (
    "SELECT g.*,"
    " (SELECT count(*) FROM party_supporters s"
    "  WHERE s.guest_id = g.id AND s.kind = 'request') AS requests,"
    " (SELECT count(*) FROM party_supporters s"
    "  WHERE s.guest_id = g.id AND s.kind = 'vote') AS votes"
    " FROM party_guests g"
)
# The columns _update_request may set; never built from input.
_REQUEST_COLUMNS = frozenset({"status", "pinned", "dj_note", "played_at"})


@dataclass(frozen=True)
class SessionRow:
    id: int
    title: str
    code: str
    started_at: float
    ended_at: float | None
    paused: bool
    announcement: str | None


@dataclass(frozen=True)
class GuestRow:
    id: str  # SHA-256 (hex) of the guest's token
    session_id: int
    name: str
    blocked: bool
    created_at: float
    last_seen_at: float
    last_request_at: float | None


@dataclass(frozen=True)
class GuestSummary:
    guest: GuestRow
    requests: int  # 'request' supports tonight
    votes: int  # 'vote' supports tonight


@dataclass(frozen=True)
class SupporterRow:
    guest_id: str
    name: str
    kind: SupportKind
    message: str | None
    created_at: float
    blocked: bool = False  # the DJ blocked this guest: their name and message are hidden


@dataclass(frozen=True)
class RequestRow:
    id: int
    session_id: int
    track_ref: str
    isrc: str | None
    match_key: str | None
    track: Track  # shared between reads: never mutate it
    status: RequestStatus
    pinned: bool
    dj_note: str | None
    created_at: float
    updated_at: float
    played_at: float | None
    supporters: tuple[SupporterRow, ...] = ()  # oldest first

    @property
    def votes(self) -> int:
        return len(self.supporters)

    @property
    def requesters(self) -> tuple[SupporterRow, ...]:
        """The 'request' supporters, oldest first."""
        return tuple(s for s in self.supporters if s.kind == "request")

    def support_of(self, guest_id: str) -> SupporterRow | None:
        return next((s for s in self.supporters if s.guest_id == guest_id), None)


@functools.lru_cache(maxsize=4096)
def _parse_track(raw: str, ref: str) -> Track:
    # The same rows are read on every poll; the JSON only changes with a requeue.
    try:
        return Track.model_validate_json(raw)
    except ValidationError:
        # A row written by a newer or broken version: still show something for it.
        try:
            provider, key = split_track_ref(ref)
        except ValueError:
            provider, key = "unknown", ref
        return Track(provider=provider, key=key, title=ref)


def _session(row: sqlite3.Row) -> SessionRow:
    return SessionRow(
        id=row["id"],
        title=row["title"],
        code=row["code"],
        started_at=row["started_at"],
        ended_at=row["ended_at"],
        paused=bool(row["paused"]),
        announcement=row["announcement"],
    )


def _guest(row: sqlite3.Row) -> GuestRow:
    return GuestRow(
        id=row["id"],
        session_id=row["session_id"],
        name=row["name"],
        blocked=bool(row["blocked"]),
        created_at=row["created_at"],
        last_seen_at=row["last_seen_at"],
        last_request_at=row["last_request_at"],
    )


def _supporter(row: sqlite3.Row) -> SupporterRow:
    return SupporterRow(
        guest_id=row["guest_id"],
        name=row["name"],
        kind="request" if row["kind"] == "request" else "vote",
        message=row["message"],
        created_at=row["created_at"],
        blocked=bool(row["blocked"]),
    )


def _request(row: sqlite3.Row, supporters: Iterable[SupporterRow]) -> RequestRow:
    return RequestRow(
        id=row["id"],
        session_id=row["session_id"],
        track_ref=row["track_ref"],
        isrc=row["isrc"],
        match_key=row["match_key"],
        track=_parse_track(row["track_json"], row["track_ref"]),
        status=row["status"],
        pinned=bool(row["pinned"]),
        dj_note=row["dj_note"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        played_at=row["played_at"],
        supporters=tuple(supporters),
    )


async def _remaining(conn: aiosqlite.Connection, request_id: int) -> int:
    rows = await conn.execute_fetchall(
        "SELECT count(*) FROM party_supporters WHERE request_id = ?", (request_id,)
    )
    return int(next(iter(rows))[0])


class PartyStore:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock

    # -- parties ---------------------------------------------------------------------------

    async def current_session(self) -> SessionRow | None:
        row = await self._db.fetchone(
            "SELECT * FROM party_sessions WHERE ended_at IS NULL ORDER BY id DESC LIMIT 1"
        )
        return None if row is None else _session(row)

    async def start_session(self, title: str, code: str) -> SessionRow:
        """End the current party (if any) and open a new one."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            await conn.execute(
                "UPDATE party_sessions SET ended_at = ? WHERE ended_at IS NULL", (now,)
            )
            rows = await conn.execute_fetchall(
                "INSERT INTO party_sessions (title, code, started_at) VALUES (?, ?, ?) RETURNING *",
                (title, code, now),
            )
        return _session(next(iter(rows)))

    async def set_title(self, session_id: int, title: str) -> None:
        await self._db.execute(
            "UPDATE party_sessions SET title = ? WHERE id = ?", (title, session_id)
        )

    async def set_paused(self, session_id: int, paused: bool) -> None:
        await self._db.execute(
            "UPDATE party_sessions SET paused = ? WHERE id = ?", (int(paused), session_id)
        )

    async def set_announcement(self, session_id: int, text: str | None) -> None:
        await self._db.execute(
            "UPDATE party_sessions SET announcement = ? WHERE id = ?", (text, session_id)
        )

    # -- guests ----------------------------------------------------------------------------

    async def add_guest(self, session_id: int, guest_id: str, name: str) -> GuestRow:
        now = self._clock.time()
        async with self._db.transaction() as conn:
            rows = await conn.execute_fetchall(
                "INSERT INTO party_guests (id, session_id, name, created_at, last_seen_at)"
                " VALUES (?, ?, ?, ?, ?) RETURNING *",
                (guest_id, session_id, name, now, now),
            )
        return _guest(next(iter(rows)))

    async def guest(self, session_id: int, guest_id: str) -> GuestRow | None:
        """The guest of this party with this id; None for a guest of an earlier party."""
        row = await self._db.fetchone(
            "SELECT * FROM party_guests WHERE id = ? AND session_id = ?", (guest_id, session_id)
        )
        return None if row is None else _guest(row)

    async def touch_guest(self, guest_id: str) -> None:
        await self._db.execute(
            "UPDATE party_guests SET last_seen_at = ? WHERE id = ?",
            (self._clock.time(), guest_id),
        )

    async def rename_guest(self, guest_id: str, name: str) -> None:
        await self._db.execute("UPDATE party_guests SET name = ? WHERE id = ?", (name, guest_id))

    async def set_blocked(self, guest_id: str, blocked: bool) -> None:
        await self._db.execute(
            "UPDATE party_guests SET blocked = ? WHERE id = ?", (int(blocked), guest_id)
        )

    async def guests(self, session_id: int, *, limit: int) -> list[GuestSummary]:
        """Newest first, with what each did tonight."""
        rows = await self._db.fetchall(
            f"{_GUEST_SUMMARY_SQL} WHERE g.session_id = ? ORDER BY g.created_at DESC, g.id LIMIT ?",
            (session_id, max(0, limit)),
        )
        return [GuestSummary(_guest(r), r["requests"], r["votes"]) for r in rows]

    async def guest_summary(self, session_id: int, guest_id: str) -> GuestSummary | None:
        row = await self._db.fetchone(
            f"{_GUEST_SUMMARY_SQL} WHERE g.session_id = ? AND g.id = ?", (session_id, guest_id)
        )
        return None if row is None else GuestSummary(_guest(row), row["requests"], row["votes"])

    async def guest_count(self, session_id: int) -> int:
        count: int = await self._db.fetchval(
            "SELECT count(*) FROM party_guests WHERE session_id = ?", (session_id,), default=0
        )
        return count

    # -- requests --------------------------------------------------------------------------

    async def requests(self, session_id: int) -> list[RequestRow]:
        """Every request of the party (withdrawn ones too), oldest first, with their
        supporters (oldest first)."""
        rows = await self._db.fetchall(
            "SELECT * FROM party_requests WHERE session_id = ? ORDER BY id", (session_id,)
        )
        support = await self._db.fetchall(
            f"{_SUPPORTERS_SQL} WHERE r.session_id = ? ORDER BY s.created_at, s.rowid",
            (session_id,),
        )
        by_request: dict[int, list[SupporterRow]] = {}
        for s in support:
            by_request.setdefault(s["request_id"], []).append(_supporter(s))
        return [_request(row, by_request.get(row["id"], ())) for row in rows]

    async def request(self, session_id: int, request_id: int) -> RequestRow | None:
        row = await self._db.fetchone(
            "SELECT * FROM party_requests WHERE id = ? AND session_id = ?",
            (request_id, session_id),
        )
        if row is None:
            return None
        support = await self._db.fetchall(
            f"{_SUPPORTERS_SQL} WHERE s.request_id = ? ORDER BY s.created_at, s.rowid",
            (request_id,),
        )
        return _request(row, (_supporter(s) for s in support))

    async def add_request(
        self,
        session_id: int,
        track: Track,
        *,
        isrc: str | None,
        match_key: str | None,
        guest_id: str,
        message: str | None,
    ) -> int:
        """A new queued request with ``guest_id`` as its requester; starts the guest's
        cooldown. Raises ``sqlite3.IntegrityError`` when the party has this track."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            rows = await conn.execute_fetchall(
                "INSERT INTO party_requests (session_id, track_ref, isrc, match_key,"
                " track_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
                " RETURNING id",
                (session_id, track.ref, isrc, match_key, track.model_dump_json(), now, now),
            )
            request_id = int(next(iter(rows))[0])
            await self._support(conn, request_id, guest_id, "request", message, now)
        return request_id

    async def add_played(
        self, session_id: int, track: Track, *, isrc: str | None, match_key: str | None
    ) -> int:
        """A track the DJ played that nobody requested: a played row without supporters.
        Raises ``sqlite3.IntegrityError`` when the party has this track."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            rows = await conn.execute_fetchall(
                "INSERT INTO party_requests (session_id, track_ref, isrc, match_key,"
                " track_json, status, played_at, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, 'played', ?, ?, ?) RETURNING id",
                (session_id, track.ref, isrc, match_key, track.model_dump_json(), now, now, now),
            )
            return int(next(iter(rows))[0])

    async def requeue(
        self, request_id: int, track: Track, *, guest_id: str, message: str | None
    ) -> None:
        """A withdrawn request asked for again: queued anew (at the back of its votes,
        unpinned, without the DJ's note), ``guest_id`` its requester."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            await conn.execute(
                "UPDATE party_requests SET status = 'queued', pinned = 0, dj_note = NULL,"
                " played_at = NULL, track_json = ?, created_at = ?, updated_at = ?"
                " WHERE id = ?",
                (track.model_dump_json(), now, now, request_id),
            )
            await conn.execute("DELETE FROM party_supporters WHERE request_id = ?", (request_id,))
            await self._support(conn, request_id, guest_id, "request", message, now)

    async def add_supporter(
        self, request_id: int, guest_id: str, kind: SupportKind, message: str | None = None
    ) -> None:
        """A 'request' support also starts the guest's cooldown."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            await self._support(conn, request_id, guest_id, kind, message, now)

    async def remove_vote(self, request_id: int, guest_id: str) -> bool:
        """Drop the guest's upvote; a 'request' support stays. A request nobody supports
        any more becomes withdrawn: True when it did."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            await conn.execute(
                "DELETE FROM party_supporters"
                " WHERE request_id = ? AND guest_id = ? AND kind = 'vote'",
                (request_id, guest_id),
            )
            if await _remaining(conn, request_id):
                return False
            await conn.execute(
                "UPDATE party_requests SET status = 'withdrawn', pinned = 0, updated_at = ?"
                " WHERE id = ? AND status = 'queued'",
                (now, request_id),
            )
        return True

    async def withdraw(self, request_id: int, guest_id: str) -> bool:
        """Drop the guest's 'request' support; a request nobody supports any more becomes
        withdrawn. True when it did."""
        now = self._clock.time()
        async with self._db.transaction() as conn:
            await conn.execute(
                "DELETE FROM party_supporters"
                " WHERE request_id = ? AND guest_id = ? AND kind = 'request'",
                (request_id, guest_id),
            )
            if await _remaining(conn, request_id):
                return False
            await conn.execute(
                "UPDATE party_requests SET status = 'withdrawn', pinned = 0, updated_at = ?"
                " WHERE id = ?",
                (now, request_id),
            )
        return True

    async def decline(self, request_id: int, note: str | None) -> None:
        await self._update_request(
            request_id, status="declined", dj_note=note, pinned=0, played_at=None
        )

    async def requeue_as_is(self, request_id: int) -> None:
        """Back to queued (the DJ's restore and unplay); the decline note goes."""
        await self._update_request(
            request_id, status="queued", dj_note=None, played_at=None, pinned=0
        )

    async def mark_played(self, request_id: int) -> None:
        await self._update_request(
            request_id, status="played", played_at=self._clock.time(), pinned=0
        )

    async def set_pinned(self, request_id: int, pinned: bool) -> None:
        await self._update_request(request_id, pinned=int(pinned))

    async def remove(self, request_id: int) -> None:
        """The DJ took it off the list: withdrawn (a guest may ask for it again)."""
        await self._update_request(request_id, status="withdrawn", pinned=0)

    async def queued_count(self, session_id: int) -> int:
        count: int = await self._db.fetchval(
            "SELECT count(*) FROM party_requests WHERE session_id = ? AND status = 'queued'",
            (session_id,),
            default=0,
        )
        return count

    # -- helpers ---------------------------------------------------------------------------

    async def _support(
        self,
        conn: aiosqlite.Connection,
        request_id: int,
        guest_id: str,
        kind: SupportKind,
        message: str | None,
        now: float,
    ) -> None:
        await conn.execute(
            "INSERT INTO party_supporters (request_id, guest_id, kind, message, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (request_id, guest_id, kind, message, now),
        )
        if kind == "request":
            await conn.execute(
                "UPDATE party_guests SET last_request_at = ? WHERE id = ?", (now, guest_id)
            )

    async def _update_request(self, request_id: int, **columns: Any) -> None:
        unknown = set(columns) - _REQUEST_COLUMNS
        if unknown:
            raise ValueError(f"not a party_requests column: {sorted(unknown)}")
        sets = ", ".join(f"{name} = ?" for name in columns)
        await self._db.execute(
            f"UPDATE party_requests SET {sets}, updated_at = ? WHERE id = ?",
            (*columns.values(), self._clock.time(), request_id),
        )
