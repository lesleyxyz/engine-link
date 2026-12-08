"""Read-only access to an Engine DJ library (``<library>/Database2/m.db``).

Engine DJ desktop may have the database open and write to it at any moment, so every read
here follows the same rules:

- The database is opened with ``mode=ro`` (never ``immutable``: Engine changes it) through
  a ``file:`` URI, with ``PRAGMA query_only``. Nothing here can create a journal, a WAL or
  any other file next to it, and nothing is ever written.
- A connection lives for one read only, and a read is one short transaction (a consistent
  snapshot of the tables it needs, fetched at once, then released).
- ``SQLITE_BUSY`` / ``SQLITE_LOCKED`` (Engine committing) is retried a few times after a
  short pause.

Schema facts (``enginedj-eaas`` findings 04, 17 and 18, checked against schema 3.0.2):

- ``Track.path`` is relative to the ``Engine Library`` folder (the parent of
  ``Database2``); ``..`` segments are resolved lexically. Streaming tracks (Beatport LINK,
  TIDAL, ...) carry ``streamingSource`` and point into a streaming cache: no owned file.
- ``Playlist`` rows form one linked list per parent (``parentListId``, 0 at the top) through
  ``nextListId``; the list whose ``nextListId`` is 0 is the last. Only persisted lists are
  shown by Engine (the others mirror lists of drives).
- ``PlaylistEntity`` rows form one linked list per playlist through ``nextEntityId`` (0:
  the last). An entity names a track as ``(databaseUuid, trackId)``, the identity in the
  track's *origin* database: it matches ``Track.originDatabaseUuid`` /
  ``Track.originTrackId``. Only when ``databaseUuid`` is this library's own uuid
  (``Information.uuid``) may ``trackId`` also be a plain ``Track.id``.
- ``Track.key`` is Engine's key index (0 = 8B, 1 = 8A, ...; -1 or NULL: unknown),
  ``rating`` 0..100, ``length`` whole seconds, ``dateAdded`` epoch seconds.
- ``AlbumArt.hash`` is the SHA-1 of a cover stored as ``Artwork/<base64url(hash)>.jpg``
  (Engine 3+); older schemas keep the image itself in ``AlbumArt.albumArt``.
- ``PerformanceData`` holds Engine's analysis and the DJ's cues per ``Track.id``, in the
  blob formats players exchange (``enginedj-eaas/perfdata``).
"""

from __future__ import annotations

import base64
import os
import sqlite3
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")

DATABASE_DIR = "Database2"
DATABASE_FILE = "m.db"
ARTWORK_DIR = "Artwork"
BUSY_TIMEOUT_S = 0.25  # sqlite's own wait per statement
BUSY_RETRIES = 6
BUSY_PAUSE_S = 0.15
MAX_ART_BYTES = 16 * 1024 * 1024

_TRACK_COLUMNS = (
    "id",
    "path",
    "filename",
    "title",
    "artist",
    "album",
    "genre",
    "label",
    "remixer",
    "comment",
    "year",
    "bpm",
    "bpmAnalyzed",
    "key",
    "rating",
    "length",
    "dateAdded",
    "albumArtId",
    "fileBytes",
    "streamingSource",
    "originDatabaseUuid",
    "originTrackId",
)
_PLAYLIST_COLUMNS = ("id", "title", "parentListId", "isPersisted", "nextListId")
_ENTITY_COLUMNS = ("id", "listId", "trackId", "databaseUuid", "nextEntityId")


class EngineLibraryError(Exception):
    """The library cannot be read (no database, not an Engine database, unreadable)."""


@dataclass(frozen=True, slots=True)
class EngineTrackRow:
    id: int
    origin_uuid: str
    origin_id: int
    path: str  # absolute, native separators
    filename: str | None
    title: str | None
    artist: str | None
    album: str | None
    genre: str | None
    label: str | None
    remixer: str | None
    comment: str | None
    year: int | None
    bpm: float | None  # COALESCE(bpmAnalyzed, bpm), as Engine shows it
    key: int | None  # Engine key index 0..23
    rating: int | None
    length_s: int | None
    date_added: int | None  # epoch seconds
    art_hash: str | None  # base64url SHA-1 of the cover (Artwork/<hash>.jpg)
    art_id: int | None  # AlbumArt.id when the row holds the image itself
    file_bytes: int | None
    streaming: str | None  # streamingSource: not an owned file

    @property
    def identity(self) -> str:
        """``<originDatabaseUuid>:<originTrackId>``: Engine's own track identity."""
        return f"{self.origin_uuid}:{self.origin_id}"


@dataclass(slots=True)
class EnginePlaylist:
    id: int
    title: str
    parent_id: int
    children: list[int] = field(default_factory=list)  # persisted child lists, UI order
    track_ids: list[int] = field(default_factory=list)  # Track.id, playlist order


@dataclass(slots=True)
class EngineSnapshot:
    uuid: str
    tracks: list[EngineTrackRow]
    playlists: dict[int, EnginePlaylist]
    roots: list[int]  # top-level persisted lists, UI order
    unresolved_entries: int = 0  # entities naming no track of this library


@dataclass(frozen=True, slots=True)
class EnginePerformance:
    beat_data: bytes | None
    overview: bytes | None
    quick_cues: bytes | None
    loops: bytes | None
    active_on_load_loops: int


# --------------------------------------------------------------------------------------
# Paths and connections
# --------------------------------------------------------------------------------------


def database_path(library: Path | str) -> Path:
    return Path(library) / DATABASE_DIR / DATABASE_FILE


def resolve_track_path(library: Path | str, rel: str) -> str:
    """``Track.path`` as an absolute path: joined to the library folder unless it is
    absolute already, ``.``/``..`` resolved lexically (no filesystem access)."""
    rel = rel.replace("\\", "/")
    joined = rel if os.path.isabs(rel) or (len(rel) > 1 and rel[1] == ":") else f"{library}/{rel}"
    return os.path.normpath(joined)


def db_signature(library: Path | str) -> tuple[int, int] | None:
    """``(mtime_ns, size)`` of ``m.db``, or None when it cannot be stat'ed. A change means
    Engine wrote to the library."""
    try:
        st = database_path(library).stat()
    except OSError:
        return None
    return st.st_mtime_ns, st.st_size


def _connect(db: Path) -> sqlite3.Connection:
    if not db.is_file():
        raise EngineLibraryError(f"{db} not found")
    # as_uri() percent-encodes spaces and the like; mode=ro never creates anything.
    uri = db.resolve().as_uri() + "?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT_S, isolation_level=None)
    try:
        con.execute("PRAGMA query_only = 1")
    except sqlite3.Error:
        con.close()
        raise
    return con


def _is_busy(exc: sqlite3.Error) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


def read_only(db: Path, fn: Callable[[sqlite3.Connection], T]) -> T:
    """Run ``fn`` in one short read transaction on a fresh read-only connection, retrying
    while Engine holds the database locked."""
    attempt = 0
    while True:
        try:
            con = _connect(db)
        except sqlite3.Error as exc:
            if _is_busy(exc) and attempt < BUSY_RETRIES:
                attempt += 1
                time.sleep(BUSY_PAUSE_S)
                continue
            raise EngineLibraryError(f"cannot open {db}: {exc}") from exc
        try:
            con.execute("BEGIN")
            try:
                return fn(con)
            finally:
                con.execute("ROLLBACK")
        except sqlite3.Error as exc:
            if _is_busy(exc) and attempt < BUSY_RETRIES:
                attempt += 1
                time.sleep(BUSY_PAUSE_S)
                continue
            raise EngineLibraryError(f"cannot read {db}: {exc}") from exc
        finally:
            con.close()


def _columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in con.execute(f"PRAGMA table_info({table})")}


def _select(con: sqlite3.Connection, table: str, wanted: Sequence[str]) -> list[dict[str, Any]]:
    """Every row of ``table`` with the ``wanted`` columns; missing columns read as None
    (older and newer schemas differ in a few)."""
    have = _columns(con, table)
    if not have:
        raise EngineLibraryError(f"no {table} table: not an Engine DJ database")
    exprs = [f'"{c}"' if c in have else f'NULL AS "{c}"' for c in wanted]
    cur = con.execute(f"SELECT {', '.join(exprs)} FROM {table}")
    return [dict(zip(wanted, row, strict=True)) for row in cur.fetchall()]


# --------------------------------------------------------------------------------------
# The snapshot
# --------------------------------------------------------------------------------------


def _text(value: Any) -> str | None:
    if isinstance(value, bytes):
        value = value.decode("utf-8", "replace")
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


def _int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def _art_name(value: Any) -> str | None:
    """The Artwork file stem for an ``AlbumArt.hash`` (20 raw bytes or 40 hex digits)."""
    raw: bytes | None = None
    if isinstance(value, bytes) and len(value) == 20:
        raw = value
    elif isinstance(value, str) and len(value) == 40:
        try:
            raw = bytes.fromhex(value)
        except ValueError:
            raw = None
    if raw is None:
        return None
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def linked_order(items: Iterable[tuple[int, int]]) -> list[int]:
    """Ids in the order of a linked list given as ``(id, next_id)`` pairs, ``next_id`` 0
    marking the last. Engine walks it backwards from the last; so does this. Entries a
    broken list leaves out (a cycle, two heads) follow in id order."""
    pairs = list(items)
    by_next: dict[int, int] = {}
    for item_id, next_id in sorted(pairs):
        by_next.setdefault(next_id, item_id)
    reverse: list[int] = []
    seen: set[int] = set()
    cursor = by_next.get(0)
    while cursor is not None and cursor not in seen:
        seen.add(cursor)
        reverse.append(cursor)
        cursor = by_next.get(cursor)
    ordered = list(reversed(reverse))
    ordered += sorted(item_id for item_id, _ in pairs if item_id not in seen)
    return ordered


def _read_snapshot(con: sqlite3.Connection, library: str) -> EngineSnapshot:
    info = con.execute("SELECT uuid FROM Information ORDER BY id LIMIT 1").fetchone()
    own_uuid = _text(info[0]) if info else None
    if not own_uuid:
        raise EngineLibraryError("the Information table names no database uuid")
    track_rows = _select(con, "Track", _TRACK_COLUMNS)
    art_rows = con.execute(
        "SELECT id, hash, albumArt IS NOT NULL AND length(albumArt) > 0 FROM AlbumArt"
    ).fetchall()
    playlist_rows = _select(con, "Playlist", _PLAYLIST_COLUMNS)
    entity_rows = _select(con, "PlaylistEntity", _ENTITY_COLUMNS)

    art: dict[int, tuple[str | None, bool]] = {
        int(a_id): (_art_name(a_hash), bool(has_blob)) for a_id, a_hash, has_blob in art_rows
    }
    tracks: list[EngineTrackRow] = []
    for r in track_rows:
        track_id = _int(r["id"])
        rel = _text(r["path"])
        if track_id is None or rel is None:
            continue
        art_id = _int(r["albumArtId"])
        art_hash, art_blob = art.get(art_id, (None, False)) if art_id is not None else (None, False)
        key = _int(r["key"])
        rating = _int(r["rating"])
        year = _int(r["year"])
        length = _int(r["length"])
        tracks.append(
            EngineTrackRow(
                id=track_id,
                origin_uuid=_text(r["originDatabaseUuid"]) or own_uuid,
                origin_id=_int(r["originTrackId"]) or track_id,
                path=resolve_track_path(library, rel),
                filename=_text(r["filename"]),
                title=_text(r["title"]),
                artist=_text(r["artist"]),
                album=_text(r["album"]),
                genre=_text(r["genre"]),
                label=_text(r["label"]),
                remixer=_text(r["remixer"]),
                comment=_text(r["comment"]),
                year=year if year and year > 0 else None,
                bpm=_float(r["bpmAnalyzed"]) or _float(r["bpm"]),
                key=key if key is not None and 0 <= key < 24 else None,
                rating=rating if rating and 0 < rating <= 100 else None,
                length_s=length if length and length > 0 else None,
                date_added=_int(r["dateAdded"]),
                art_hash=art_hash,
                art_id=art_id if art_blob else None,
                file_bytes=_int(r["fileBytes"]),
                streaming=_text(r["streamingSource"]),
            )
        )

    by_origin = {(t.origin_uuid, t.origin_id): t.id for t in tracks}
    own_ids = {t.id for t in tracks}

    def resolve_entry(db_uuid: str | None, track_id: int | None) -> int | None:
        if track_id is None:
            return None
        found = by_origin.get((db_uuid or own_uuid, track_id))
        if found is None and (db_uuid or own_uuid) == own_uuid and track_id in own_ids:
            found = track_id
        return found

    playlists: dict[int, EnginePlaylist] = {}
    siblings: dict[int, list[tuple[int, int]]] = {}
    for r in playlist_rows:
        list_id = _int(r["id"])
        if list_id is None or not _int(r["isPersisted"]):
            continue
        parent = _int(r["parentListId"]) or 0
        playlists[list_id] = EnginePlaylist(
            id=list_id, title=_text(r["title"]) or f"Playlist {list_id}", parent_id=parent
        )
        siblings.setdefault(parent, []).append((list_id, _int(r["nextListId"]) or 0))
    for parent, items in siblings.items():
        ordered = linked_order(items)
        if parent in playlists:
            playlists[parent].children = ordered
    roots = linked_order(siblings.get(0, []))
    # A persisted list under a parent that is not shown is unreachable, as in Engine.
    reachable: set[int] = set()
    stack = list(roots)
    while stack:
        list_id = stack.pop()
        if list_id in reachable or list_id not in playlists:
            continue
        reachable.add(list_id)
        stack.extend(playlists[list_id].children)
    playlists = {k: v for k, v in playlists.items() if k in reachable}

    entities: dict[int, list[tuple[int, int]]] = {}
    targets: dict[int, int | None] = {}
    for r in entity_rows:
        entity_id, list_id = _int(r["id"]), _int(r["listId"])
        if entity_id is None or list_id not in playlists:
            continue
        entities.setdefault(list_id, []).append((entity_id, _int(r["nextEntityId"]) or 0))
        targets[entity_id] = resolve_entry(_text(r["databaseUuid"]), _int(r["trackId"]))
    unresolved = 0
    for list_id, items in entities.items():
        ids: list[int] = []
        for entity_id in linked_order(items):
            target = targets.get(entity_id)
            if target is None:
                unresolved += 1
            else:
                ids.append(target)
        playlists[list_id].track_ids = list(dict.fromkeys(ids))
    return EngineSnapshot(
        uuid=own_uuid,
        tracks=tracks,
        playlists=playlists,
        roots=[r for r in roots if r in playlists],
        unresolved_entries=unresolved,
    )


def read_snapshot(library: Path | str) -> EngineSnapshot:
    """Tracks and persisted playlists of the library (blocking; run it in a thread)."""
    lib = os.path.normpath(str(library))
    return read_only(database_path(lib), lambda con: _read_snapshot(con, lib))


def read_performance(library: Path | str, track_id: int) -> EnginePerformance | None:
    """One track's ``PerformanceData`` row, as stored (blocking)."""

    def read(con: sqlite3.Connection) -> EnginePerformance | None:
        row = con.execute(
            "SELECT beatData, overviewWaveFormData, quickCues, loops, activeOnLoadLoops"
            " FROM PerformanceData WHERE trackId = ?",
            (track_id,),
        ).fetchone()
        if row is None:
            return None

        def blob(value: Any) -> bytes | None:
            return bytes(value) if isinstance(value, bytes) and value else None

        return EnginePerformance(
            beat_data=blob(row[0]),
            overview=blob(row[1]),
            quick_cues=blob(row[2]),
            loops=blob(row[3]),
            active_on_load_loops=_int(row[4]) or 0,
        )

    return read_only(database_path(library), read)


def read_album_art(library: Path | str, art_id: int) -> bytes | None:
    """An image stored in ``AlbumArt.albumArt`` itself (older schemas), or None."""

    def read(con: sqlite3.Connection) -> bytes | None:
        row = con.execute("SELECT albumArt FROM AlbumArt WHERE id = ?", (art_id,)).fetchone()
        value = row[0] if row else None
        return (
            bytes(value) if isinstance(value, bytes) and 0 < len(value) <= MAX_ART_BYTES else None
        )

    return read_only(database_path(library), read)


def read_artwork_file(library: Path | str, art_hash: str) -> bytes | None:
    """``Artwork/<hash>.jpg``, or None (read-only file access)."""
    if not art_hash or "/" in art_hash or "\\" in art_hash or art_hash.startswith("."):
        return None
    path = Path(library) / ARTWORK_DIR / f"{art_hash}.jpg"
    try:
        if path.stat().st_size > MAX_ART_BYTES:
            return None
        with path.open("rb") as fh:
            data = fh.read()
    except OSError:
        return None
    return data or None
