"""Provider track indexes: SQLite FTS5 plus structured columns, partitioned by provider.

Providers never touch the database; they get ``TrackIndex.view(provider_id)`` as
``ProviderContext.index`` (see ``TrackIndexView`` in ``providers/base.py`` for the full
contract of every method). Resolvers get read access through ``ResolverContext.index_for``.

Storage (migration 0001): ``track_index`` holds one row per (provider, key) with the Track
JSON and the columns used for filters and matching; ``track_index_fts`` is a regular FTS5
table whose rowid equals ``track_index.rowid`` (upserts must keep rowids stable); and
``track_index_members`` holds ordered collection membership.

FTS text per track: title, artists, mix, remixers, album, label, genre. User text becomes
an FTS5 query of quoted tokens (so no FTS syntax can be injected), every token required,
the last one as a prefix: ``daft pu`` -> ``"daft" "pu"*``.
"""

from __future__ import annotations

import json
import logging
import math
import re
import sqlite3
from collections import OrderedDict
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import aiosqlite

from hub.core.clock import Clock
from hub.core.engine_values import filter_key, parse_bpm_value, round_bpm
from hub.core.models import FilterField, Track, TrackFilter
from hub.core.musickeys import MusicalKey, parse_key
from hub.core.text import (
    join_artists,
    normalize_for_match,
    normalize_query,
    sanitize,
    strip_accents,
)
from hub.providers.base import TrackIndexView
from hub.storage.db import Database

log = logging.getLogger(__name__)

# Runs of letters and digits: the same split the unicode61 tokenizer makes (it treats
# punctuation, symbols, marks and "_" as separators), so a quoted token is always one plain
# FTS token and can never carry FTS syntax.
_TOKEN_RE = re.compile(r"[^\W_]+")
_MAX_QUERY_TOKENS = 32

_UPSERT_CHUNK = 500  # tracks per statement and per transaction (15 parameters each)
_KEY_CHUNK = 500  # keys per IN (...) list
_MEMBER_CHUNK = 5000  # membership rows per executemany
_SCAN_BATCH = 1000  # candidate rows fetched per step in filter()
_DISTINCT_MEMO_SIZE = 128

_COLUMNS = (
    "provider, key, title, artist, album, genre, label, bpm, key_camelot, isrc,"
    " duration_ms, match_artist, match_title, data, updated_at"
)
_ROW_MARKS = "(" + ",".join("?" * 15) + ")"
_DERIVED = (
    "title",
    "artist",
    "album",
    "genre",
    "label",
    "bpm",
    "key_camelot",
    "isrc",
    "duration_ms",
    "match_artist",
    "match_title",
    "data",
)
# The upsert keeps the rowid (the FTS row's key) and skips rows that did not change, so a
# periodic rescan of an unchanged library rewrites nothing. RETURNING lists exactly the
# rows inserted or updated, i.e. the FTS rows to replace.
_UPSERT_TAIL = (
    " ON CONFLICT (provider, key) DO UPDATE SET "
    + ", ".join(f"{c} = excluded.{c}" for c in (*_DERIVED, "updated_at"))
    + " WHERE "
    + " OR ".join(f"track_index.{c} IS NOT excluded.{c}" for c in _DERIVED)
    + " RETURNING rowid, key"
)

_FTS_SUBQUERY = "t.rowid IN (SELECT rowid FROM track_index_fts WHERE track_index_fts MATCH ?)"

# Every collection set through set_collection() also gets one marker row, so it keeps
# existing while it has no members (an empty playlist, or every track deleted) until
# delete_collection(). Its key is a zero-length BLOB: SQLite never considers a BLOB equal
# to TEXT, so the marker can never join a real track (not even one whose key is "").
_MARKER_POSITION = -1
_MARKER_KEY = b""


# --------------------------------------------------------------------------------------
# Text helpers
# --------------------------------------------------------------------------------------


def _tokens(text: str | None) -> list[str]:
    return _TOKEN_RE.findall(normalize_query(text))


def fts_query(text: str) -> str | None:
    """Safe FTS5 MATCH expression for free text, or None when it has no searchable token."""
    tokens = _tokens(text)[:_MAX_QUERY_TOKENS]
    if not tokens:
        return None
    return " ".join(f'"{token}"' for token in tokens) + "*"


def _exact_group(value: str) -> str | None:
    """FTS expression requiring every token of ``value`` (no prefix), or None."""
    tokens = _tokens(value)
    if not tokens:
        return None
    return " AND ".join(f'"{token}"' for token in tokens)


def _fts_text(track: Track) -> str:
    parts = [
        track.title,
        *track.artists,
        track.mix or "",
        *track.remixers,
        track.album or "",
        track.label or "",
        track.genre or "",
    ]
    # Folded like queries (case, accents, compatibility forms), so matching does not
    # depend on how either side was normalized.
    return normalize_query(" ".join(p for p in parts if p))


def _norm_isrc(isrc: str | None) -> str | None:
    if not isrc:
        return None
    return re.sub(r"[^0-9A-Za-z]", "", isrc).upper() or None


def _is_utf8(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _clean(value: str | None) -> str | None:
    return sanitize(value) or None


def _bpm_value(bpm: float | None) -> float | None:
    if bpm is None or not math.isfinite(bpm) or bpm <= 0:
        return None
    return float(bpm)


def _parse_bpm(value: str) -> int | None:
    # Engine DJ's rounding (halves up), the value its browse columns show.
    return parse_bpm_value(value)


def _camelot_order(key: MusicalKey) -> tuple[int, int]:
    return key.number, 0 if key.minor else 1  # 1A, 1B, 2A, ...


def _text_values(values: Iterable[str | None], limit: int) -> list[str]:
    """Distinct non-empty values, one spelling per case-insensitive group (the smallest),
    sorted case- and accent-insensitively."""
    best: dict[str, str] = {}
    for value in values:
        if not value:
            continue
        folded = value.casefold()
        current = best.get(folded)
        if current is None or value < current:
            best[folded] = value
    order = sorted(best, key=lambda f: (strip_accents(f), f))
    return [best[f] for f in order[:limit]]


def _row_for(provider: str, track: Track, now: float) -> tuple[tuple[Any, ...], str]:
    """The ``track_index`` row and FTS text for one track. Raises when it cannot be stored
    (e.g. lone surrogates, which pydantic refuses to serialize)."""
    data = track.model_dump_json()
    if not _is_utf8(track.key):
        raise ValueError("key is not valid UTF-8")
    music_key = parse_key(track.key_camelot) or parse_key(track.key_text)
    row = (
        provider,
        track.key,
        sanitize(track.title),
        join_artists(track.artists),
        _clean(track.album),
        _clean(track.genre),
        _clean(track.label),
        _bpm_value(track.bpm),
        music_key.camelot if music_key else None,
        _norm_isrc(track.isrc),
        track.duration_ms,
        normalize_for_match(track.artists[0]) if track.artists else "",
        normalize_for_match(track.title),
        data,
        now,
    )
    return row, _fts_text(track)


def _decode(row: sqlite3.Row) -> Track | None:
    try:
        return Track.model_validate_json(row["data"])
    except ValueError as exc:  # pydantic's ValidationError is a ValueError
        log.warning("index: skipping malformed row %r (%s)", row["key"], type(exc).__name__)
        return None


def _decode_all(rows: Iterable[sqlite3.Row]) -> list[Track]:
    return [t for t in (_decode(row) for row in rows) if t is not None]


async def _run(conn: aiosqlite.Connection, sql: str, params: Sequence[Any] = ()) -> int:
    cursor = await conn.execute(sql, params)
    try:
        return cursor.rowcount
    finally:
        await cursor.close()


def _marks(count: int) -> str:
    return ",".join("?" * count)


RowCheck = Callable[[sqlite3.Row], bool]


def _bpm_check(wanted: set[int]) -> RowCheck:
    def check(row: sqlite3.Row) -> bool:
        return round_bpm(row["bpm"]) in wanted

    return check


def _column_check(column: str, wanted: set[str]) -> RowCheck:
    def check(row: sqlite3.Row) -> bool:
        value = row[column]
        return value is not None and value.casefold() in wanted

    return check


def _artist_check(wanted: set[str]) -> RowCheck:
    def check(row: sqlite3.Row) -> bool:
        try:
            artists = json.loads(row["artists_json"] or "[]")
        except ValueError:
            return False
        return isinstance(artists, list) and any(
            isinstance(a, str) and sanitize(a).casefold() in wanted for a in artists
        )

    return check


# --------------------------------------------------------------------------------------
# The index
# --------------------------------------------------------------------------------------


class TrackIndex:
    def __init__(self, db: Database, clock: Clock) -> None:
        self._db = db
        self._clock = clock
        self._views: dict[str, _ProviderIndexView] = {}
        # Bumped before and after every write to track rows; distinct_values() results are
        # memoized against it (a scan over 50k Track JSONs costs tens of milliseconds).
        self._generation = 0
        self._distinct_memo: OrderedDict[tuple[Any, ...], tuple[int, tuple[str, ...]]] = (
            OrderedDict()
        )

    def view(self, provider: str) -> TrackIndexView:
        """A ``TrackIndexView`` bound to one provider."""
        view = self._views.get(provider)
        if view is None:
            view = self._views[provider] = _ProviderIndexView(self, provider)
        return view

    # -- writes --------------------------------------------------------------------------

    async def upsert(self, provider: str, tracks: Sequence[Track]) -> None:
        now = self._clock.time()
        rows: dict[str, tuple[tuple[Any, ...], str]] = {}  # last occurrence of a key wins
        for track in tracks:
            try:
                rows[track.key] = _row_for(provider, track, now)
            except Exception as exc:
                log.warning(
                    "index %s: skipping a track that cannot be stored (%s)",
                    provider,
                    type(exc).__name__,
                )
        items = list(rows.values())
        # Chunked transactions: a 50k-track scan never holds the write lock for long.
        for start in range(0, len(items), _UPSERT_CHUNK):
            await self._upsert_chunk(items[start : start + _UPSERT_CHUNK])

    async def _upsert_chunk(self, chunk: list[tuple[tuple[Any, ...], str]]) -> None:
        sql = f"INSERT INTO track_index ({_COLUMNS}) VALUES " + ",".join([_ROW_MARKS] * len(chunk))
        params = [value for row, _ in chunk for value in row]
        fts_text = {row[1]: text for row, text in chunk}
        self._generation += 1
        try:
            async with self._db.transaction() as conn:
                changed = await conn.execute_fetchall(sql + _UPSERT_TAIL, params)
                if changed:
                    await conn.executemany(
                        "INSERT OR REPLACE INTO track_index_fts (rowid, text) VALUES (?, ?)",
                        [(row[0], fts_text[row[1]]) for row in changed],
                    )
        finally:
            self._generation += 1

    async def delete(self, provider: str, keys: Sequence[str]) -> None:
        wanted = [k for k in dict.fromkeys(keys) if _is_utf8(k)]
        for start in range(0, len(wanted), _KEY_CHUNK):
            chunk = wanted[start : start + _KEY_CHUNK]
            marks = _marks(len(chunk))
            self._generation += 1
            try:
                async with self._db.transaction() as conn:
                    gone = await conn.execute_fetchall(
                        f"DELETE FROM track_index WHERE provider = ? AND key IN ({marks})"
                        " RETURNING rowid",
                        (provider, *chunk),
                    )
                    if gone:
                        await conn.executemany(
                            "DELETE FROM track_index_fts WHERE rowid = ?",
                            [(row[0],) for row in gone],
                        )
                    await _run(
                        conn,
                        f"DELETE FROM track_index_members WHERE provider = ? AND key IN ({marks})",
                        (provider, *chunk),
                    )
            finally:
                self._generation += 1

    async def clear(self, provider: str) -> None:
        while True:
            self._generation += 1
            try:
                async with self._db.transaction() as conn:
                    gone = list(
                        await conn.execute_fetchall(
                            "DELETE FROM track_index WHERE rowid IN"
                            " (SELECT rowid FROM track_index WHERE provider = ? LIMIT ?)"
                            " RETURNING rowid",
                            (provider, _UPSERT_CHUNK),
                        )
                    )
                    if gone:
                        await conn.executemany(
                            "DELETE FROM track_index_fts WHERE rowid = ?",
                            [(row[0],) for row in gone],
                        )
            finally:
                self._generation += 1
            if len(gone) < _UPSERT_CHUNK:
                break
        while True:
            async with self._db.transaction() as conn:
                count = await _run(
                    conn,
                    "DELETE FROM track_index_members WHERE (provider, collection, position) IN"
                    " (SELECT provider, collection, position FROM track_index_members"
                    " WHERE provider = ? LIMIT ?)",
                    (provider, _MEMBER_CHUNK),
                )
            if count < _MEMBER_CHUNK:
                break

    # -- reads ---------------------------------------------------------------------------

    async def get(self, provider: str, key: str) -> Track | None:
        if not _is_utf8(key):
            return None  # never storable, so never stored
        row = await self._db.fetchone(
            "SELECT key, data FROM track_index WHERE provider = ? AND key = ?", (provider, key)
        )
        return None if row is None else _decode(row)

    async def get_many(self, provider: str, keys: Sequence[str]) -> dict[str, Track]:
        wanted = [k for k in dict.fromkeys(keys) if _is_utf8(k)]
        found: dict[str, Track] = {}
        for start in range(0, len(wanted), _KEY_CHUNK):
            chunk = wanted[start : start + _KEY_CHUNK]
            rows = await self._db.fetchall(
                "SELECT key, data FROM track_index WHERE provider = ?"
                f" AND key IN ({_marks(len(chunk))})",
                (provider, *chunk),
            )
            for row in rows:
                track = _decode(row)
                if track is not None:
                    found[row["key"]] = track
        return {k: found[k] for k in wanted if k in found}

    async def keys(self, provider: str) -> set[str]:
        rows = await self._db.fetchall(
            "SELECT key FROM track_index WHERE provider = ?", (provider,)
        )
        return {row[0] for row in rows}

    async def count(self, provider: str) -> int:
        count: int = await self._db.fetchval(
            "SELECT count(*) FROM track_index WHERE provider = ?", (provider,), default=0
        )
        return count

    async def search(self, provider: str | None, text: str, limit: int = 50) -> list[Track]:
        """FTS search; ``provider=None`` searches every provider's index."""
        query = fts_query(text)
        if query is None or limit <= 0:
            return []
        sql = (
            "SELECT t.key, t.data FROM track_index_fts"
            " JOIN track_index t ON t.rowid = track_index_fts.rowid"
            " WHERE track_index_fts MATCH ?"
        )
        params: list[Any] = [query]
        if provider is not None:
            sql += " AND t.provider = ?"
            params.append(provider)
        sql += " ORDER BY bm25(track_index_fts), t.rowid LIMIT ?"
        params.append(limit)
        return _decode_all(await self._db.fetchall(sql, params))

    # -- collections ---------------------------------------------------------------------

    async def set_collection(self, provider: str, collection: str, keys: Sequence[str]) -> None:
        if not _is_utf8(collection):
            log.warning("index %s: skipping a collection whose name cannot be stored", provider)
            return
        # A key that is not valid UTF-8 can never be indexed (upsert skips it), so it is
        # dropped here instead of failing the whole collection.
        members = [k for k in keys if _is_utf8(k)]
        rows = await self._db.fetchall(
            "SELECT position, key FROM track_index_members WHERE provider = ? AND collection = ?"
            " ORDER BY position",
            (provider, collection),
        )
        exists = any(row[0] == _MARKER_POSITION for row in rows)
        # Periodic rescans usually find nothing changed: skip the rewrite. (A concurrent
        # set_collection of the same collection is a race either way.)
        if exists and [row[1] for row in rows if row[0] >= 0] == members:
            return
        async with self._db.transaction() as conn:
            await _run(
                conn,
                "DELETE FROM track_index_members WHERE provider = ? AND collection = ?",
                (provider, collection),
            )
            await _run(
                conn,
                "INSERT INTO track_index_members (provider, collection, position, key)"
                " VALUES (?, ?, ?, ?)",
                (provider, collection, _MARKER_POSITION, _MARKER_KEY),
            )
            for start in range(0, len(members), _MEMBER_CHUNK):
                await conn.executemany(
                    "INSERT INTO track_index_members (provider, collection, position, key)"
                    " VALUES (?, ?, ?, ?)",
                    [
                        (provider, collection, start + i, key)
                        for i, key in enumerate(members[start : start + _MEMBER_CHUNK])
                    ],
                )

    async def collection(
        self, provider: str, collection: str, offset: int = 0, limit: int | None = None
    ) -> list[Track]:
        if (limit is not None and limit <= 0) or not _is_utf8(collection):
            return []
        rows = await self._db.fetchall(
            "SELECT t.key, t.data FROM track_index_members m"
            " JOIN track_index t ON t.provider = m.provider AND t.key = m.key"
            " WHERE m.provider = ? AND m.collection = ? AND m.position >= 0"
            " ORDER BY m.position LIMIT ? OFFSET ?",
            (provider, collection, -1 if limit is None else limit, max(0, offset)),
        )
        return _decode_all(rows)

    async def collection_count(self, provider: str, collection: str) -> int:
        if not _is_utf8(collection):
            return 0
        count: int = await self._db.fetchval(
            "SELECT count(*) FROM track_index_members m"
            " JOIN track_index t ON t.provider = m.provider AND t.key = m.key"
            " WHERE m.provider = ? AND m.collection = ? AND m.position >= 0",
            (provider, collection),
            default=0,
        )
        return count

    async def collections(self, provider: str, prefix: str = "") -> dict[str, int]:
        # The marker row makes empty collections (and those whose tracks were all
        # deleted) show up with 0; it never joins a track, so it is never counted.
        sql = (
            "SELECT m.collection, count(t.key) FROM track_index_members m"
            " LEFT JOIN track_index t ON t.provider = m.provider AND t.key = m.key"
            " WHERE m.provider = ?"
        )
        params: list[Any] = [provider]
        if prefix:
            if not _is_utf8(prefix):
                return {}
            sql += " AND substr(m.collection, 1, ?) = ?"
            params += [len(prefix), prefix]
        rows = await self._db.fetchall(sql + " GROUP BY m.collection", params)
        return {row[0]: row[1] for row in rows}

    async def delete_collection(self, provider: str, collection: str) -> None:
        if not _is_utf8(collection):
            return
        await self._db.execute(
            "DELETE FROM track_index_members WHERE provider = ? AND collection = ?",
            (provider, collection),
        )

    # -- matching ------------------------------------------------------------------------

    async def find_by_isrc(self, provider: str, isrc: str) -> list[Track]:
        norm = _norm_isrc(isrc)
        if norm is None:
            return []
        rows = await self._db.fetchall(
            "SELECT key, data FROM track_index WHERE provider = ? AND isrc = ? ORDER BY rowid",
            (provider, norm),
        )
        return _decode_all(rows)

    async def find_by_artist_title(
        self, provider: str, artist: str, title: str, limit: int = 20
    ) -> list[Track]:
        match_artist, match_title = normalize_for_match(artist), normalize_for_match(title)
        if not match_artist or not match_title or limit <= 0:
            return []
        rows = await self._db.fetchall(
            "SELECT key, data FROM track_index"
            " WHERE provider = ? AND match_artist = ? AND match_title = ?"
            " ORDER BY rowid LIMIT ?",
            (provider, match_artist, match_title, limit),
        )
        return _decode_all(rows)

    # -- browse columns ------------------------------------------------------------------

    async def distinct_values(
        self,
        provider: str | None,
        field: FilterField,
        *,
        text: str | None = None,
        limit: int = 500,
    ) -> list[str]:
        """``provider=None`` covers every provider's index. BPMs are integers rounded as
        Engine DJ rounds them (``"128"``, halves up); keys are Camelot strings."""
        if field not in ("genre", "artist", "album", "bpm", "key"):
            raise ValueError(f"unknown filter field: {field!r}")
        if limit <= 0:
            return []
        match: str | None = None
        if text:
            match = fts_query(text)
            if match is None:
                return []  # nothing in the text can match anything
        memo_key = (provider, field, match, limit)
        hit = self._distinct_memo.get(memo_key)
        if hit is not None and hit[0] == self._generation:
            self._distinct_memo.move_to_end(memo_key)
            return list(hit[1])
        generation = self._generation
        values = await self._distinct(provider, field, match, limit)
        if generation == self._generation:
            self._distinct_memo[memo_key] = (generation, tuple(values))
            self._distinct_memo.move_to_end(memo_key)
            while len(self._distinct_memo) > _DISTINCT_MEMO_SIZE:
                self._distinct_memo.popitem(last=False)
        return values

    async def _distinct(
        self, provider: str | None, field: FilterField, match: str | None, limit: int
    ) -> list[str]:
        scope, params = "", []
        if provider is not None:
            # With a text match, "+" keeps the planner driving from the (usually much
            # smaller) FTS result instead of walking every row of the provider.
            scope += " AND +t.provider = ?" if match is not None else " AND t.provider = ?"
            params.append(provider)
        if match is not None:
            scope += f" AND {_FTS_SUBQUERY}"
            params.append(match)
        if field == "artist":
            rows = await self._db.fetchall(
                "SELECT DISTINCT j.value FROM track_index t, json_each(t.data, '$.artists') j"
                f" WHERE j.type = 'text'{scope}",
                params,
            )
            return _text_values((sanitize(row[0]) for row in rows), limit)
        if field in ("genre", "album"):
            rows = await self._db.fetchall(
                f"SELECT DISTINCT t.{field} FROM track_index t"
                f" WHERE t.{field} IS NOT NULL AND t.{field} != ''{scope}",
                params,
            )
            return _text_values((row[0] for row in rows), limit)
        if field == "bpm":
            rows = await self._db.fetchall(
                f"SELECT DISTINCT t.bpm FROM track_index t WHERE t.bpm IS NOT NULL{scope}", params
            )
            # Rounded like filter() rounds, so every listed value selects its own tracks.
            bpms = {round_bpm(row[0]) for row in rows}
            return [str(bpm) for bpm in sorted(b for b in bpms if b is not None)][:limit]
        rows = await self._db.fetchall(
            f"SELECT DISTINCT t.key_camelot FROM track_index t"
            f" WHERE t.key_camelot IS NOT NULL{scope}",
            params,
        )
        keys = {k for k in (parse_key(row[0]) for row in rows) if k is not None}
        return [k.camelot for k in sorted(keys, key=_camelot_order)][:limit]

    async def filter(
        self, provider: str | None, filters: Sequence[TrackFilter], limit: int = 500
    ) -> list[Track]:
        """``genre``/``artist``/``album`` match case-insensitively (artist matches any one of
        the track's artists); ``bpm`` values match the BPM rounded as Engine DJ rounds it
        (halves up); ``key`` values are Engine's decimal key index or any spelling
        ``musickeys.parse_key`` understands."""
        if limit <= 0:
            return []
        conds: list[str] = []
        params: list[Any] = []
        checks: list[RowCheck] = []
        fts_groups: list[str] = []
        need_artists = False
        if provider is not None:
            # "+": walk rows in rowid order (or the FTS candidates) instead of sorting the
            # provider's rows by rowid again for every batch.
            conds.append("+t.provider = ?")
            params.append(provider)
        for f in filters:
            values = [v for v in f.values if isinstance(v, str)]
            if f.field == "key":
                camelots = sorted({k.camelot for k in map(filter_key, values) if k is not None})
                if not camelots:
                    return []  # OR over nothing matches nothing
                conds.append(f"t.key_camelot IN ({_marks(len(camelots))})")
                params += camelots
            elif f.field == "bpm":
                bpms = {b for b in map(_parse_bpm, values) if b is not None}
                if not bpms:
                    return []
                # Superset in SQL, exact (Python) rounding in the check.
                conds.append("(" + " OR ".join(["(t.bpm >= ? AND t.bpm <= ?)"] * len(bpms)) + ")")
                for bpm in sorted(bpms):
                    params += [bpm - 0.5, bpm + 0.5]
                checks.append(_bpm_check(bpms))
            elif f.field in ("genre", "album", "artist"):
                wanted = {sanitize(v).casefold() for v in values} - {""}
                if not wanted:
                    return []
                # SQLite cannot casefold beyond ASCII, so the FTS index (case- and
                # accent-insensitive) narrows the candidates and Python decides exactly.
                groups = [_exact_group(v) for v in sorted(wanted)]
                if all(groups):
                    fts_groups.append(" OR ".join(f"({g})" for g in groups))
                if f.field == "artist":
                    need_artists = True
                    checks.append(_artist_check(wanted))
                else:
                    checks.append(_column_check(f.field, wanted))
            else:
                raise ValueError(f"unknown filter field: {f.field!r}")
        if fts_groups:
            conds.append(_FTS_SUBQUERY)
            params.append(" AND ".join(f"({g})" for g in fts_groups))
        columns = "t.rowid AS rid, t.key, t.genre, t.album, t.bpm, t.data"
        if need_artists:
            columns += ", json_extract(t.data, '$.artists') AS artists_json"
        where = " AND ".join([*conds, "t.rowid > ?"])
        sql = f"SELECT {columns} FROM track_index t WHERE {where} ORDER BY t.rowid LIMIT ?"
        out: list[Track] = []
        last_rowid = -(2**63)
        while len(out) < limit:
            rows = await self._db.fetchall(sql, [*params, last_rowid, _SCAN_BATCH])
            for row in rows:
                if all(check(row) for check in checks) and (track := _decode(row)) is not None:
                    out.append(track)
                    if len(out) >= limit:
                        break
            if len(rows) < _SCAN_BATCH:
                break
            last_rowid = rows[-1]["rid"]
        return out


class _ProviderIndexView:
    """``TrackIndexView`` bound to one provider."""

    def __init__(self, index: TrackIndex, provider: str) -> None:
        self._index = index
        self._provider = provider

    async def upsert(self, tracks: Sequence[Track]) -> None:
        await self._index.upsert(self._provider, tracks)

    async def delete(self, keys: Sequence[str]) -> None:
        await self._index.delete(self._provider, keys)

    async def clear(self) -> None:
        await self._index.clear(self._provider)

    async def get(self, key: str) -> Track | None:
        return await self._index.get(self._provider, key)

    async def get_many(self, keys: Sequence[str]) -> dict[str, Track]:
        return await self._index.get_many(self._provider, keys)

    async def keys(self) -> set[str]:
        return await self._index.keys(self._provider)

    async def count(self) -> int:
        return await self._index.count(self._provider)

    async def search(self, text: str, limit: int = 50) -> list[Track]:
        return await self._index.search(self._provider, text, limit)

    async def set_collection(self, collection: str, keys: Sequence[str]) -> None:
        await self._index.set_collection(self._provider, collection, keys)

    async def collection(
        self, collection: str, offset: int = 0, limit: int | None = None
    ) -> list[Track]:
        return await self._index.collection(self._provider, collection, offset, limit)

    async def collection_count(self, collection: str) -> int:
        return await self._index.collection_count(self._provider, collection)

    async def collections(self, prefix: str = "") -> dict[str, int]:
        return await self._index.collections(self._provider, prefix)

    async def delete_collection(self, collection: str) -> None:
        await self._index.delete_collection(self._provider, collection)

    async def find_by_isrc(self, isrc: str) -> list[Track]:
        return await self._index.find_by_isrc(self._provider, isrc)

    async def find_by_artist_title(self, artist: str, title: str, limit: int = 20) -> list[Track]:
        return await self._index.find_by_artist_title(self._provider, artist, title, limit)

    async def distinct_values(
        self, field: FilterField, *, text: str | None = None, limit: int = 500
    ) -> list[str]:
        return await self._index.distinct_values(self._provider, field, text=text, limit=limit)

    async def filter(self, filters: Sequence[TrackFilter], limit: int = 500) -> list[Track]:
        return await self._index.filter(self._provider, filters, limit)
