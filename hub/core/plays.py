"""History: the tracks players loaded onto their decks, one playlist per day, per month.

``HubCore.track_loading`` (the edge's ``library.LoadObserver``, ``POST /loading``) records
every load here: when, the track, the player (its address) and the deck. EAAS reports a
load after a successful GetTrack, which names no deck, so ``deck`` stays NULL for now.

A load counts for the local day it happened on, where a day starts at
``[history] day_starts_at`` (06:00: a gig past midnight stays one day). The day is fixed
when the load is recorded. The same track loaded again on the same player within
``dedupe_window_s`` (a reload) is not recorded again. ``keep_days`` drops older days.

The tree (``core/tree.py``) shows the top-level *History* folder, one folder per month
(``"2026-10 October"``) and in it one playlist per day (``"2026-10-25 Sun"``), newest
first; a day lists each track once, in the order it was first loaded.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, tzinfo
from typing import NamedTuple

from hub.config import HistoryConfig
from hub.core.clock import Clock
from hub.storage.db import Database

_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_MONTHS = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)


class PlayedLoad(NamedTuple):
    id: int
    track_ref: str
    peer: str | None
    deck: int | None
    loaded_at: float
    day: str  # "YYYY-MM-DD"
    new_day: bool  # the first load of its day


class PlayedDay(NamedTuple):
    day: str  # "YYYY-MM-DD"
    tracks: int  # distinct tracks (rows its playlist shows)


def day_title(day: str) -> str:
    """``"2026-10-25 Sun"``."""
    return f"{day} {_WEEKDAYS[date.fromisoformat(day).weekday()]}"


def month_title(month: str) -> str:
    """``"2026-10 October"`` for ``"2026-10"``."""
    return f"{month} {_MONTHS[int(month[5:7]) - 1]}"


def _day_start(text: str) -> timedelta:
    hours, _, minutes = text.partition(":")
    return timedelta(hours=int(hours), minutes=int(minutes))


def _player(peer: str | None) -> str | None:
    """The player's host from ``"ip:port"``: a player may reconnect from another port."""
    if not peer:
        return None
    host, sep, port = peer.rpartition(":")
    if sep and host and port.isdigit():
        return host.strip("[]")
    return peer


class PlayHistory:
    def __init__(
        self, db: Database, clock: Clock, config: HistoryConfig, *, tz: tzinfo | None = None
    ) -> None:
        """``tz``: the zone days are counted in; None is the machine's local time."""
        self._db = db
        self._clock = clock
        self._config = config
        self._tz = tz
        self._start = _day_start(config.day_starts_at)

    def day_of(self, timestamp: float) -> str:
        """The day (``"YYYY-MM-DD"``) a load at ``timestamp`` counts for."""
        local = datetime.fromtimestamp(timestamp, self._tz)  # naive local time when None
        return (local - self._start).date().isoformat()

    def _cutoff(self) -> str:
        """The oldest day kept ("" keeps every day)."""
        keep = self._config.keep_days
        if keep <= 0:
            return ""
        today = date.fromisoformat(self.day_of(self._clock.time()))
        return (today - timedelta(days=keep - 1)).isoformat()

    async def record(
        self, track_ref: str, *, peer: str | None, deck: int | None = None
    ) -> PlayedLoad | None:
        """Record a load; None when it is a reload of the same track on the same player
        within ``dedupe_window_s`` (not recorded). The first load of a day also drops the
        days ``keep_days`` no longer keeps."""
        now = self._clock.time()
        day = self.day_of(now)
        window = self._config.dedupe_window_s
        async with self._db.transaction() as conn:
            if window > 0:
                recent = await conn.execute_fetchall(
                    "SELECT peer FROM play_history WHERE track_ref = ? AND loaded_at > ?",
                    (track_ref, now - window),
                )
                player = _player(peer)
                if any(_player(row["peer"]) == player for row in recent):
                    return None
            known = await conn.execute_fetchall(
                "SELECT 1 FROM play_history WHERE day = ? LIMIT 1", (day,)
            )
            new_day = not list(known)
            inserted = await conn.execute_fetchall(
                "INSERT INTO play_history (track_ref, peer, deck, loaded_at, day)"
                " VALUES (?, ?, ?, ?, ?) RETURNING id",
                (track_ref, peer, deck, now, day),
            )
            cutoff = self._cutoff()
            if new_day and cutoff:
                cursor = await conn.execute("DELETE FROM play_history WHERE day < ?", (cutoff,))
                await cursor.close()
        load_id = next(iter(inserted))["id"]
        return PlayedLoad(load_id, track_ref, peer, deck, now, day, new_day)

    async def days(self) -> list[PlayedDay]:
        """The kept days with loads, newest first."""
        rows = await self._db.fetchall(
            "SELECT day, count(DISTINCT track_ref) AS tracks FROM play_history"
            " WHERE day >= ? GROUP BY day ORDER BY day DESC",
            (self._cutoff(),),
        )
        return [PlayedDay(row["day"], row["tracks"]) for row in rows]

    async def tracks(self, day: str) -> list[str]:
        """The refs loaded on ``day``, each once, in the order first loaded."""
        rows = await self._db.fetchall(
            "SELECT track_ref FROM play_history WHERE day = ? GROUP BY track_ref ORDER BY min(id)",
            (day,),
        )
        return [row["track_ref"] for row in rows]

    async def prune(self) -> int:
        """Drop the days ``keep_days`` no longer keeps; the number of loads dropped."""
        cutoff = self._cutoff()
        if not cutoff:
            return 0
        result = await self._db.execute("DELETE FROM play_history WHERE day < ?", (cutoff,))
        return max(0, result.rowcount)
