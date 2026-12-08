"""Change feed (hub/core/changes.py): fan-out, bounded queues that coalesce for slow
subscribers, and shutdown."""

from __future__ import annotations

import asyncio

import pytest

from hub.core.api import ChangeBatch, ChangeSubscription
from hub.core.changes import ChangeBroadcaster, ChangeFeed, merge_batches


def ids(*values: str) -> ChangeBatch:
    return ChangeBatch(playlist_ids=values)


HIERARCHY = ChangeBatch(hierarchy_changed=True)


async def take(feed: ChangeFeed, timeout: float = 1.0) -> ChangeBatch:
    return await asyncio.wait_for(anext(feed), timeout)


def test_merge_batches_unions_ids_in_order_and_ors_the_flag() -> None:
    merged = merge_batches(ids("1", "2"), HIERARCHY, ids("2", "3"), ids())
    assert merged == ChangeBatch(hierarchy_changed=True, playlist_ids=("1", "2", "3"))
    assert merge_batches(ids("1"), ids("1")) == ids("1")
    assert merge_batches() == ChangeBatch()


def test_merge_batches_unions_track_ids_too() -> None:
    merged = merge_batches(
        ChangeBatch(track_ids=("7", "8")), ids("1"), ChangeBatch(track_ids=("8", "9"))
    )
    assert merged == ChangeBatch(playlist_ids=("1",), track_ids=("7", "8", "9"))


async def test_a_track_only_batch_is_delivered() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    hub.publish(ChangeBatch(track_ids=("42",)))
    assert await take(feed) == ChangeBatch(track_ids=("42",))


async def test_a_feed_is_a_change_subscription() -> None:
    feed = ChangeBroadcaster().subscribe()
    assert isinstance(feed, ChangeFeed)
    subscription: ChangeSubscription = feed  # structural check for type checkers
    assert aiter(subscription) is feed


async def test_batches_arrive_in_order() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    hub.publish(ids("1"))
    hub.publish(HIERARCHY)
    hub.publish(ids("2", "3"))
    assert [await take(feed) for _ in range(3)] == [ids("1"), HIERARCHY, ids("2", "3")]
    assert feed.pending == 0


async def test_a_waiting_reader_wakes_up() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    reader = asyncio.ensure_future(take(feed))
    await asyncio.sleep(0.01)
    assert not reader.done()
    hub.publish(ids("9"))
    assert await reader == ids("9")


async def test_empty_batches_are_dropped() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    hub.publish(ChangeBatch())
    hub.publish(ids("1"))
    assert await take(feed) == ids("1")
    assert feed.pending == 0


async def test_every_subscriber_gets_every_batch() -> None:
    hub = ChangeBroadcaster()
    a, b = hub.subscribe(), hub.subscribe()
    assert hub.subscribers == 2
    hub.publish(ids("1"))
    assert await take(a) == ids("1")
    assert await take(b) == ids("1")


async def test_a_slow_subscriber_gets_coalesced_batches() -> None:
    hub = ChangeBroadcaster(max_pending=3)
    slow, fast = hub.subscribe(), hub.subscribe()
    received: list[ChangeBatch] = []
    for n in range(10):
        hub.publish(ids(str(n)))
        received.append(await take(fast))  # the fast reader keeps up, batch by batch
    assert received == [ids(str(n)) for n in range(10)]
    assert slow.pending <= 3
    got = [await take(slow) for _ in range(slow.pending)]
    # Nothing is lost: every id is still announced, in first-seen order.
    flat = [pid for batch in got for pid in batch.playlist_ids]
    assert flat == [str(n) for n in range(10)]
    assert len(got) < 10


async def test_coalescing_keeps_the_hierarchy_flag() -> None:
    hub = ChangeBroadcaster(max_pending=1)
    feed = hub.subscribe()
    hub.publish(ids("1"))
    hub.publish(HIERARCHY)
    hub.publish(ids("2", "1"))
    assert feed.pending == 1
    assert await take(feed) == ChangeBatch(hierarchy_changed=True, playlist_ids=("1", "2"))


async def test_close_ends_iteration_and_unsubscribes() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    reader = asyncio.ensure_future(anext(feed))
    await asyncio.sleep(0.01)
    feed.close()
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(reader, 1.0)
    assert hub.subscribers == 0 and feed.closed
    hub.publish(ids("1"))  # no longer delivered
    assert feed.pending == 0
    feed.close()  # idempotent


async def test_closing_the_broadcaster_ends_every_feed() -> None:
    hub = ChangeBroadcaster()
    a, b = hub.subscribe(), hub.subscribe()
    hub.publish(ids("1"))
    hub.close()
    assert hub.closed and hub.subscribers == 0
    for feed in (a, b):
        with pytest.raises(StopAsyncIteration):
            await take(feed)
    late = hub.subscribe()
    with pytest.raises(StopAsyncIteration):
        await take(late)
    hub.publish(ids("2"))  # ignored after close


async def test_async_for_stops_when_closed() -> None:
    hub = ChangeBroadcaster()
    feed = hub.subscribe()
    seen: list[ChangeBatch] = []

    async def consume() -> None:
        async for batch in feed:
            seen.append(batch)
            if len(seen) == 2:
                feed.close()

    task = asyncio.ensure_future(consume())
    hub.publish(ids("1"))
    hub.publish(ids("2"))
    hub.publish(ids("3"))
    await asyncio.wait_for(task, 1.0)
    assert seen == [ids("1"), ids("2")]
