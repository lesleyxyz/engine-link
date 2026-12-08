"""The SQLite storage layer itself (hub/storage/db.py): WAL, migrations, transactions,
write serialization and the reader pool."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from hub.storage.db import Database, load_migrations

EXPECTED_TABLES = {
    "kv",
    "wire_ids",
    "catalog",
    "cache",
    "artwork",
    "search_history",
    "wanted",
    "blobs",
    "audio_manifest",
    "engine_events",
    "track_index",
    "track_index_fts",
    "track_index_members",
    "schema_migrations",
}


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


async def _kv_count(db: Database) -> int:
    count: int = await db.fetchval("SELECT count(*) FROM kv")
    return count


def test_memory_database_is_refused() -> None:
    with pytest.raises(ValueError):
        Database(":memory:")


async def test_wal_mode_is_on(db: Database) -> None:
    mode = await db.fetchval("PRAGMA journal_mode")
    assert str(mode).lower() == "wal"
    await db.kv_set("t", "k", 1)
    assert db.path.with_name(db.path.name + "-wal").exists()


async def test_schema_is_created(db: Database) -> None:
    rows = await db.fetchall("SELECT name FROM sqlite_master WHERE type = 'table'")
    names = {row[0] for row in rows}
    assert EXPECTED_TABLES <= names


async def test_migrations_are_idempotent_across_reopen(tmp_path: Path) -> None:
    path = tmp_path / "hub.sqlite3"
    expected = [version for version, _name, _sql in load_migrations()]
    async with Database(path) as first:
        rows = await first.fetchall("SELECT version FROM schema_migrations ORDER BY version")
        assert [row[0] for row in rows] == expected
        await first.kv_set("test", "survives", {"a": [1, 2]})
    for _ in range(2):
        async with Database(path) as again:
            rows = await again.fetchall("SELECT version FROM schema_migrations ORDER BY version")
            assert [row[0] for row in rows] == expected  # nothing applied twice
            assert await again.kv_get("test", "survives") == {"a": [1, 2]}


async def test_load_migrations_is_ordered_and_named() -> None:
    migrations = load_migrations()
    assert migrations, "at least the initial migration exists"
    versions = [version for version, _name, _sql in migrations]
    assert versions == sorted(versions)
    assert migrations[0][0] == 1 and migrations[0][1] == "initial"


async def test_transaction_commits(db: Database) -> None:
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('t', 'a', '1', 0)"
        )
        # The transaction sees its own write; the reader pool does not, yet.
        own = await conn.execute_fetchall("SELECT count(*) FROM kv")
        assert next(iter(own))[0] == 1
        assert await _kv_count(db) == 0
    assert await db.kv_get("t", "a") == 1


async def test_transaction_rolls_back_on_exception(db: Database) -> None:
    with pytest.raises(RuntimeError, match="boom"):
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('t', 'a', '1', 0)"
            )
            raise RuntimeError("boom")
    assert await _kv_count(db) == 0
    assert not db.writer.in_transaction
    # The write lock was released and the writer still works.
    await db.kv_set("t", "b", 2)
    assert await db.kv_get("t", "b") == 2


async def test_transaction_rolls_back_on_cancellation(db: Database) -> None:
    inside = asyncio.Event()

    async def writer() -> None:
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('t', 'a', '1', 0)"
            )
            inside.set()
            await asyncio.sleep(30)

    task = asyncio.create_task(writer())
    await inside.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await _kv_count(db) == 0
    await asyncio.wait_for(db.kv_set("t", "b", 2), 2.0)  # lock released
    assert await db.kv_get("t", "b") == 2


async def test_failed_statement_inside_transaction_rolls_back_everything(db: Database) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO wire_ids (kind, ref, created_at) VALUES ('track', 'p:a', 0)"
            )
            await conn.execute(
                "INSERT INTO wire_ids (kind, ref, created_at) VALUES ('album', 'p:b', 0)"
            )
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 0


async def test_executemany_is_atomic(db: Database) -> None:
    rows = [("track", "p:a", 0.0), ("track", "p:b", 0.0), ("bogus", "p:c", 0.0)]
    with pytest.raises(sqlite3.IntegrityError):
        await db.executemany("INSERT INTO wire_ids (kind, ref, created_at) VALUES (?, ?, ?)", rows)
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 0


async def test_concurrent_execute_calls_are_serialized_and_all_land(db: Database) -> None:
    await asyncio.gather(
        *(
            db.execute(
                "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('c', ?, ?, 0)",
                (f"k{i}", str(i)),
            )
            for i in range(200)
        )
    )
    assert await _kv_count(db) == 200


async def test_concurrent_transactions_never_interleave(db: Database) -> None:
    await db.kv_set("c", "counter", 0)

    async def increment() -> None:
        async with db.transaction() as conn:
            rows = await conn.execute_fetchall(
                "SELECT value FROM kv WHERE namespace = 'c' AND key = 'counter'"
            )
            value = int(next(iter(rows))[0])
            await asyncio.sleep(0)  # give every other incrementer a chance to interleave
            await conn.execute(
                "UPDATE kv SET value = ? WHERE namespace = 'c' AND key = 'counter'",
                (str(value + 1),),
            )

    await asyncio.gather(*(increment() for _ in range(50)))
    assert await db.kv_get("c", "counter") == 50


async def test_readers_see_committed_writes(db: Database) -> None:
    # Alternate writes and reads; the reader pool round-robins over its connections.
    for i in range(10):
        await db.kv_set("r", "k", i)
        assert await db.kv_get("r", "k") == i
        assert await db.kv_get("r", "k") == i


async def test_readers_are_not_blocked_by_an_open_write_transaction(db: Database) -> None:
    await db.kv_set("r", "before", 1)
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('r', 'during', '2', 0)"
        )
        # WAL: readers answer at once from the last committed state.
        count = await asyncio.wait_for(db.fetchval("SELECT count(*) FROM kv"), 2.0)
        assert count == 1
    assert await _kv_count(db) == 2


async def test_readers_are_read_only(db: Database) -> None:
    with pytest.raises(sqlite3.OperationalError):
        await db.fetchall(
            "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('x', 'y', '1', 0)"
        )


async def test_kv_roundtrip_and_overwrite(db: Database) -> None:
    assert await db.kv_get("ns", "missing") is None
    value = {"token": "abc", "list": [1, 2.5, "é", None], "nested": {"ok": True}}
    await db.kv_set("ns", "k", value)
    assert await db.kv_get("ns", "k") == value
    await db.kv_set("ns", "k", "replaced")
    assert await db.kv_get("ns", "k") == "replaced"
    # Namespaces are separate.
    await db.kv_set("other", "k", 7)
    assert await db.kv_get("ns", "k") == "replaced"
    assert await db.kv_get("other", "k") == 7


async def test_fetch_helpers(db: Database) -> None:
    assert await db.fetchone("SELECT 1 WHERE 0") is None
    assert await db.fetchval("SELECT 1 WHERE 0", default="d") == "d"
    row = await db.fetchone("SELECT 1 AS one, 'two' AS two")
    assert row is not None and row["one"] == 1 and row["two"] == "two"
    result = await db.execute(
        "INSERT INTO kv (namespace, key, value, updated_at) VALUES ('e', 'k', '1', 0)"
    )
    assert result.rowcount == 1


async def test_closed_database_refuses_work(tmp_path: Path) -> None:
    database = Database(tmp_path / "hub.sqlite3")
    with pytest.raises(RuntimeError):
        await database.fetchone("SELECT 1")
    await database.open()
    await database.close()
    with pytest.raises(RuntimeError):
        await database.execute("SELECT 1")
    with pytest.raises(RuntimeError):
        await database.fetchone("SELECT 1")
