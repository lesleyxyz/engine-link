"""SQLite storage: one writer connection, a few reader connections, WAL mode.

RPC paths read through the reader pool, so a long background write (a library scan, a
cache refill) never makes Engine wait behind it. Writes are serialized by one asyncio lock;
multi-statement writes go through ``transaction()``.

Migrations are numbered SQL files in ``hub/storage/migrations`` (``0001_name.sql``), each
applied once, atomically, and recorded in ``schema_migrations``.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import re
import sqlite3
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from importlib import resources
from pathlib import Path
from typing import Any, NamedTuple

import aiosqlite

MIGRATIONS_PACKAGE = "hub.storage.migrations"
_MIGRATION_RE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")

Params = Sequence[Any] | dict[str, Any]


class ExecResult(NamedTuple):
    rowcount: int
    lastrowid: int | None


def load_migrations() -> list[tuple[int, str, str]]:
    """Return ``(version, name, sql)`` for every migration file, in version order."""
    found: list[tuple[int, str, str]] = []
    for entry in resources.files(MIGRATIONS_PACKAGE).iterdir():
        m = _MIGRATION_RE.match(entry.name)
        if m:
            found.append((int(m.group(1)), m.group(2), entry.read_text(encoding="utf-8")))
    found.sort()
    versions = [v for v, _, _ in found]
    if len(versions) != len(set(versions)):
        raise RuntimeError(f"duplicate migration versions: {versions}")
    return found


class Database:
    def __init__(self, path: Path | str, *, readers: int = 2) -> None:
        if str(path) == ":memory:":
            raise ValueError("Database needs a file path (WAL and multiple connections)")
        self.path = Path(path)
        self._reader_count = max(1, readers)
        self._writer: aiosqlite.Connection | None = None
        self._readers: list[aiosqlite.Connection] = []
        self._reader_cycle: itertools.cycle[aiosqlite.Connection] | None = None
        self._write_lock = asyncio.Lock()

    # -- lifecycle -----------------------------------------------------------------------

    async def open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._writer = await self._connect()
        mode = await self._writer.execute_fetchall("PRAGMA journal_mode=WAL")
        if str(next(iter(mode))[0]).lower() != "wal":
            raise RuntimeError(f"could not enable WAL on {self.path}")
        await self._migrate()
        for _ in range(self._reader_count):
            reader = await self._connect()
            await reader.execute("PRAGMA query_only=ON")
            self._readers.append(reader)
        self._reader_cycle = itertools.cycle(self._readers)

    async def close(self) -> None:
        for conn in [*self._readers, self._writer]:
            if conn is not None:
                await conn.close()
        self._readers = []
        self._reader_cycle = None
        self._writer = None

    async def __aenter__(self) -> Database:
        await self.open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def _connect(self) -> aiosqlite.Connection:
        conn = await aiosqlite.connect(self.path, isolation_level=None)
        conn.row_factory = sqlite3.Row
        await conn.execute("PRAGMA busy_timeout=5000")
        await conn.execute("PRAGMA foreign_keys=ON")
        await conn.execute("PRAGMA synchronous=NORMAL")
        await conn.execute("PRAGMA temp_store=MEMORY")
        return conn

    @property
    def writer(self) -> aiosqlite.Connection:
        if self._writer is None:
            raise RuntimeError("database is not open")
        return self._writer

    def _reader(self) -> aiosqlite.Connection:
        if self._reader_cycle is None:
            raise RuntimeError("database is not open")
        return next(self._reader_cycle)

    # -- migrations ----------------------------------------------------------------------

    async def _migrate(self) -> None:
        w = self.writer
        await w.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at REAL NOT NULL)"
        )
        rows = await w.execute_fetchall("SELECT version FROM schema_migrations")
        applied = {row[0] for row in rows}
        for version, name, sql in load_migrations():
            if version in applied:
                continue
            # executescript() commits any open transaction first, so BEGIN and COMMIT live
            # inside the script to keep each migration atomic.
            record = (
                "INSERT INTO schema_migrations (version, name, applied_at) "
                f"VALUES ({version}, '{name}', unixepoch('subsec'));"
            )
            try:
                await w.executescript(f"BEGIN IMMEDIATE;\n{sql}\n{record}\nCOMMIT;")
            except Exception:
                if w.in_transaction:
                    await w.execute("ROLLBACK")
                raise

    # -- writes --------------------------------------------------------------------------

    async def execute(self, sql: str, params: Params = ()) -> ExecResult:
        async with self._write_lock:
            async with self.writer.execute(sql, params) as cur:
                return ExecResult(cur.rowcount, cur.lastrowid)

    async def executemany(self, sql: str, seq: Iterable[Params]) -> None:
        async with self.transaction() as conn:
            await conn.executemany(sql, seq)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        """Serialized write transaction. Read through the yielded connection inside it to
        see your own uncommitted writes."""
        async with self._write_lock:
            w = self.writer
            await w.execute("BEGIN IMMEDIATE")
            try:
                yield w
            except BaseException:
                # Shielded so a second cancellation cannot leave the transaction open.
                await asyncio.shield(w.execute("ROLLBACK"))
                raise
            else:
                await asyncio.shield(w.execute("COMMIT"))

    # -- reads ---------------------------------------------------------------------------

    async def fetchone(self, sql: str, params: Params = ()) -> sqlite3.Row | None:
        async with self._reader().execute(sql, params) as cur:
            row: sqlite3.Row | None = await cur.fetchone()
            return row

    async def fetchall(self, sql: str, params: Params = ()) -> list[sqlite3.Row]:
        async with self._reader().execute(sql, params) as cur:
            rows: list[sqlite3.Row] = list(await cur.fetchall())
            return rows

    async def fetchval(self, sql: str, params: Params = (), default: Any = None) -> Any:
        row = await self.fetchone(sql, params)
        return default if row is None else row[0]

    # -- small key-value store (hub token, provider markers, ...) -------------------------

    async def kv_get(self, namespace: str, key: str) -> Any | None:
        raw = await self.fetchval(
            "SELECT value FROM kv WHERE namespace = ? AND key = ?", (namespace, key)
        )
        return None if raw is None else json.loads(raw)

    async def kv_set(self, namespace: str, key: str, value: Any) -> None:
        await self.execute(
            "INSERT INTO kv (namespace, key, value, updated_at) VALUES (?, ?, ?, unixepoch('subsec'))"
            " ON CONFLICT (namespace, key) DO UPDATE SET value = excluded.value,"
            " updated_at = excluded.updated_at",
            (namespace, key, json.dumps(value)),
        )
