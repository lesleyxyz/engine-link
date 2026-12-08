"""Stable wire ids (hub/core/ids.py)."""

from __future__ import annotations

import asyncio
import random
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from hub.core.ids import IdRegistry
from hub.storage.db import Database
from tests.fakes import FakeClock


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def registry(db: Database, clock: FakeClock) -> IdRegistry:
    reg = IdRegistry(db, clock)
    await reg.load()
    return reg


def _forbid_db(db: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the database must not be touched")

    for name in ("fetchone", "fetchall", "fetchval", "execute", "executemany", "transaction"):
        monkeypatch.setattr(db, name, boom)


def _is_canonical(wire_id: str) -> bool:
    return wire_id.isascii() and wire_id.isdigit() and str(int(wire_id)) == wire_id


async def test_batch_keeps_order_and_duplicates(registry: IdRegistry) -> None:
    refs = ["p:a", "p:b", "p:a", "p:c", "p:b", "p:a"]
    ids = await registry.wire_ids("track", refs)
    assert len(ids) == len(refs)
    assert ids[0] == ids[2] == ids[5]
    assert ids[1] == ids[4]
    assert len(set(ids)) == 3
    assert all(_is_canonical(i) for i in ids)
    # Allocated in first-appearance order.
    assert int(ids[0]) < int(ids[1]) < int(ids[3])


async def test_one_transaction_per_batch(
    registry: IdRegistry, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = db.transaction
    opened = 0

    @asynccontextmanager
    async def counting() -> AsyncIterator[Any]:
        nonlocal opened
        opened += 1
        async with real() as conn:
            yield conn

    monkeypatch.setattr(db, "transaction", counting)
    refs = [f"p:{i}" for i in range(1234)]
    ids = await registry.wire_ids("track", refs)
    assert opened == 1
    assert len(set(ids)) == 1234
    # Known refs never open another one.
    await registry.wire_ids("track", list(reversed(refs)))
    assert opened == 1


async def test_known_refs_are_answered_from_memory(
    registry: IdRegistry, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = await registry.wire_ids("track", ["p:a", "p:b"])
    node = await registry.node_id("p/folder")
    _forbid_db(db, monkeypatch)
    assert await registry.wire_ids("track", ["p:b", "p:a"]) == [ids[1], ids[0]]
    assert await registry.track_id("p:a") == ids[0]
    assert await registry.node_id("p/folder") == node
    assert await registry.resolve(ids[1]) == ("track", "p:b")
    assert registry.peek("track", "p:a") == ids[0]


async def test_ids_are_stable_across_close_and_reopen(tmp_path: Path, clock: FakeClock) -> None:
    path = tmp_path / "hub.sqlite3"
    async with Database(path) as db:
        reg = IdRegistry(db, clock)
        await reg.load()
        tracks = await reg.wire_ids("track", ["local:1", "youtube:abc", "beatport:9"])
        node = await reg.node_id("local/folder:/music")
    async with Database(path) as db:
        reg = IdRegistry(db, clock)
        await reg.load()
        assert reg.peek("track", "youtube:abc") == tracks[1]
        assert reg.peek("node", "local/folder:/music") == node
        assert await reg.wire_ids("track", ["beatport:9", "local:1", "youtube:abc"]) == [
            tracks[2],
            tracks[0],
            tracks[1],
        ]
        assert await reg.resolve(node) == ("node", "local/folder:/music")
        fresh = await reg.track_id("local:2")
        assert int(fresh) > max(int(i) for i in [*tracks, node])


async def test_ids_are_stable_even_without_load(db: Database, clock: FakeClock) -> None:
    first = IdRegistry(db, clock)
    ids = await first.wire_ids("track", ["p:a", "p:b"])
    second = IdRegistry(db, clock)  # no load(): falls back to the table
    assert second.peek("track", "p:a") is None
    assert await second.wire_ids("track", ["p:b", "p:a", "p:new"]) == [ids[1], ids[0], "3"]
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 3


async def test_tracks_and_nodes_share_one_sequence(registry: IdRegistry) -> None:
    # The same string as a track ref and as a node ref gets two different ids.
    track = await registry.track_id("hub:x")
    node = await registry.node_id("hub:x")
    assert track != node
    assert await registry.resolve(track) == ("track", "hub:x")
    assert await registry.resolve(node) == ("node", "hub:x")


async def test_concurrent_overlapping_allocations_agree(registry: IdRegistry, db: Database) -> None:
    rng = random.Random(1234)
    pool = [f"prov:{i}" for i in range(100)]
    batches = [rng.sample(pool, rng.randint(1, 40)) for _ in range(50)]
    for batch in batches:
        batch += rng.sample(batch, min(3, len(batch)))  # duplicates inside a batch too
    results = await asyncio.gather(*(registry.wire_ids("track", b) for b in batches))
    seen: dict[str, str] = {}
    for batch, ids in zip(batches, results, strict=True):
        for ref, wire_id in zip(batch, ids, strict=True):
            assert seen.setdefault(ref, wire_id) == wire_id
    used = {ref for batch in batches for ref in batch}
    assert len(set(seen.values())) == len(used)
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == len(used)
    for ref, wire_id in seen.items():
        assert await registry.resolve(wire_id) == ("track", ref)


async def test_an_id_is_never_reused_after_its_row_is_deleted(
    db: Database, clock: FakeClock
) -> None:
    reg = IdRegistry(db, clock)
    a, b = await reg.wire_ids("track", ["p:a", "p:b"])
    await db.execute("DELETE FROM wire_ids WHERE id = ?", (int(b),))
    reg = IdRegistry(db, clock)
    await reg.load()
    assert await reg.resolve(b) is None
    c = await reg.track_id("p:c")
    assert int(c) > int(b) > int(a)
    again = await reg.track_id("p:b")  # re-allocated, but never with its old id
    assert again not in (a, b, c)


@pytest.mark.parametrize(
    "garbage",
    [
        "",
        "-1",
        "+1",
        "0",
        "007",
        "1e3",
        "1.0",
        " 12",
        "12 ",
        "1_000",
        "0x10",
        "12a",
        "１２",  # fullwidth digits
        "١٢",  # Arabic-Indic digits
        "²",  # superscript two: str.isdigit() says True
        "9" * 19,  # > 2**63 - 1
        "9223372036854775808",  # 2**63
        "1" * 400,
        "1\x00",
        "\udc80",
    ],
)
async def test_resolve_rejects_garbage_without_touching_the_db(
    registry: IdRegistry, db: Database, monkeypatch: pytest.MonkeyPatch, garbage: str
) -> None:
    _forbid_db(db, monkeypatch)
    assert await registry.resolve(garbage) is None


async def test_resolve_rejects_non_strings(
    registry: IdRegistry, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _forbid_db(db, monkeypatch)
    for value in (None, 12, b"12", 1.0, ["1"]):
        assert await registry.resolve(value) is None  # type: ignore[arg-type]


async def test_resolve_largest_valid_id_and_unknown_ids(registry: IdRegistry) -> None:
    assert await registry.resolve(str(2**63 - 1)) is None  # valid shape, never allocated
    assert await registry.resolve("424242") is None


async def test_resolve_falls_back_to_the_db(db: Database, clock: FakeClock) -> None:
    writer = IdRegistry(db, clock)
    wire_id = await writer.node_id("hub/search-history/daft punk")
    reader = IdRegistry(db, clock)  # never loaded
    assert reader.peek("node", "hub/search-history/daft punk") is None
    assert await reader.resolve(wire_id) == ("node", "hub/search-history/daft punk")
    # ... and remembers it.
    assert reader.peek("node", "hub/search-history/daft punk") == wire_id


async def test_peek_never_allocates(registry: IdRegistry, db: Database) -> None:
    assert registry.peek("track", "p:nothing") is None
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 0


async def test_unknown_kind_is_rejected(registry: IdRegistry) -> None:
    with pytest.raises(ValueError):
        await registry.wire_ids("album", ["p:a"])  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        registry.peek("album", "p:a")  # type: ignore[arg-type]


async def test_unencodable_ref_fails_cleanly(registry: IdRegistry, db: Database) -> None:
    with pytest.raises(ValueError):
        await registry.wire_ids("track", ["p:ok", "p:\udc80bad"])
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 0
    assert registry.peek("track", "p:ok") is None


async def test_failed_transaction_leaves_memory_untouched(
    registry: IdRegistry, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = db.transaction

    @asynccontextmanager
    async def failing_commit() -> AsyncIterator[Any]:
        async with real() as conn:
            yield conn
            raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(db, "transaction", failing_commit)
    with pytest.raises(sqlite3.OperationalError):
        await registry.wire_ids("track", ["p:x", "p:y"])
    monkeypatch.undo()
    assert registry.peek("track", "p:x") is None
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 0
    # And the next attempt works.
    ids = await registry.wire_ids("track", ["p:x", "p:y"])
    assert await registry.resolve(ids[0]) == ("track", "p:x")


async def test_refs_with_separators_and_unicode(registry: IdRegistry) -> None:
    refs = ["spotify:spotify:track:6rqhFgbbKwnb9MLmUQDhG6", "local:C:\\Music\\Beyoncé.flac", "p:"]
    ids = await registry.wire_ids("track", refs)
    for ref, wire_id in zip(refs, ids, strict=True):
        assert await registry.resolve(wire_id) == ("track", ref)


async def test_empty_batch(registry: IdRegistry) -> None:
    assert await registry.wire_ids("track", []) == []


async def test_load_is_idempotent(registry: IdRegistry, db: Database, clock: FakeClock) -> None:
    ids = await registry.wire_ids("node", ["hub/wanted", "local/all"])
    await registry.load()
    await registry.load()
    assert await registry.wire_ids("node", ["local/all", "hub/wanted"]) == [ids[1], ids[0]]
    assert await db.fetchval("SELECT count(*) FROM wire_ids") == 2


async def test_id_order_follows_allocation_not_ref_order(registry: IdRegistry) -> None:
    # Ids say nothing about list position: a later batch never renumbers earlier refs.
    first = await registry.wire_ids("track", ["p:z", "p:y"])
    second = await registry.wire_ids("track", ["p:a", "p:y", "p:z"])
    assert second[1:] == [first[1], first[0]]
    assert int(second[0]) > max(int(i) for i in first)
