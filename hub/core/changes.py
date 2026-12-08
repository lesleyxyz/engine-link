"""The core's change feed for EventStream ``push`` mode.

``ChangeBroadcaster.publish`` hands a ``ChangeBatch`` to every subscriber without ever
blocking: each subscriber has a small bounded queue, and when a slow subscriber's queue is
full its pending batches are coalesced into one (union of the playlist and track ids, OR of
the hierarchy flag). Nothing is lost that matters, because a change event only tells Engine
to re-read; a reader that falls behind gets fewer, bigger batches instead of a growing
backlog.
"""

from __future__ import annotations

import asyncio
from collections import deque

from hub.core.api import ChangeBatch


def merge_batches(*batches: ChangeBatch) -> ChangeBatch:
    """One batch covering all of ``batches``: OR of the hierarchy flags, union of the
    playlist ids and of the track ids, each in first-seen order."""
    ids: dict[str, None] = {}
    tracks: dict[str, None] = {}
    hierarchy = False
    for batch in batches:
        hierarchy = hierarchy or batch.hierarchy_changed
        ids.update(dict.fromkeys(batch.playlist_ids))
        tracks.update(dict.fromkeys(batch.track_ids))
    return ChangeBatch(
        hierarchy_changed=hierarchy, playlist_ids=tuple(ids), track_ids=tuple(tracks)
    )


def _is_empty(batch: ChangeBatch) -> bool:
    return not batch.hierarchy_changed and not batch.playlist_ids and not batch.track_ids


class ChangeFeed:
    """One subscriber (implements ``ChangeSubscription``). Iterating yields batches until
    ``close()`` or the broadcaster closes; then iteration ends."""

    def __init__(self, broadcaster: ChangeBroadcaster, max_pending: int) -> None:
        self._broadcaster = broadcaster
        self._max_pending = max(1, max_pending)
        self._pending: deque[ChangeBatch] = deque()
        self._wakeup = asyncio.Event()
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def pending(self) -> int:
        return len(self._pending)

    def _push(self, batch: ChangeBatch) -> None:
        if self._closed:
            return
        if len(self._pending) >= self._max_pending:
            # A slow reader: fold everything waiting plus the new batch into one.
            merged = merge_batches(*self._pending, batch)
            self._pending.clear()
            self._pending.append(merged)
        else:
            self._pending.append(batch)
        self._wakeup.set()

    def _end(self) -> None:
        self._closed = True
        self._pending.clear()
        self._wakeup.set()

    def __aiter__(self) -> ChangeFeed:
        return self

    async def __anext__(self) -> ChangeBatch:
        while not self._pending:
            if self._closed:
                raise StopAsyncIteration
            self._wakeup.clear()
            await self._wakeup.wait()
        if self._closed:
            raise StopAsyncIteration
        return self._pending.popleft()

    def close(self) -> None:
        """Unsubscribe. A pending ``__anext__`` ends with ``StopAsyncIteration``."""
        if self._closed:
            return
        self._broadcaster._discard(self)
        self._end()


class ChangeBroadcaster:
    def __init__(self, *, max_pending: int = 8) -> None:
        self._max_pending = max(1, max_pending)
        self._feeds: list[ChangeFeed] = []
        self._closed = False

    @property
    def subscribers(self) -> int:
        return len(self._feeds)

    @property
    def closed(self) -> bool:
        return self._closed

    def subscribe(self) -> ChangeFeed:
        feed = ChangeFeed(self, self._max_pending)
        if self._closed:
            feed._end()  # the core has stopped: the feed ends at once
        else:
            self._feeds.append(feed)
        return feed

    def publish(self, batch: ChangeBatch) -> None:
        """Queue ``batch`` for every subscriber. Never blocks; empty batches are dropped."""
        if self._closed or _is_empty(batch):
            return
        for feed in list(self._feeds):
            feed._push(batch)

    def close(self) -> None:
        """End every feed (their iteration stops) and refuse new subscribers."""
        self._closed = True
        feeds, self._feeds = self._feeds, []
        for feed in feeds:
            feed._end()

    def _discard(self, feed: ChangeFeed) -> None:
        if feed in self._feeds:
            self._feeds.remove(feed)
