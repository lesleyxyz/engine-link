"""The library tree Engine browses: Requests (party mode only), Search History, Wanted,
History, Downloads, then one folder per provider.

Hub-owned nodes use the reserved provider ``hub``:

- ``hub/requests``: the party's Requests playlist (``hub/party``, docs/party.md), first,
  and only while party mode runs; its title is ``[party] playlist_title``.
- ``hub/search-history``: the Search History folder; ``hub/search-history/<query_norm>``
  is one playlist per history entry.
- ``hub/wanted``: the Wanted playlist.
- ``hub/played``: the History folder (``core/plays.py``); ``hub/played/<YYYY-MM>`` is one
  folder per month and ``hub/played/<YYYY-MM-DD>`` one playlist per day, newest first.
- ``hub/downloads``: the Downloads folder (``core/downloads.py``), only while ``hub get``
  holds a list; ``hub/downloads/<id>`` is one playlist per list, newest first.
- ``hub/provider/<pid>``: each provider's top-level folder.
- ``hub/part/<n>/<pid>/<key>``: part ``n`` of a playlist that was split because it holds
  more than ``browse.max_tracks_per_list`` tracks.
- ``hub/tests``: the "Hub tests" playlist (``core/testtracks.py``), last, and only while a
  test file is registered or ``[debug] test_tracks`` is on.

Provider nodes keep their own ``Node.ref``.

Each provider's part of the tree is a *materialized subtree* (``ProviderTrees``): built in
the background from ``browse_roots`` and, breadth first, ``browse`` of every folder (the
same page request GetTracks makes, so building warms its cache), bounded by
``browse.max_tree_depth``, ``browse.max_tree_nodes_per_provider`` and four concurrent browse
calls per provider. Subtrees are kept in memory and persisted in the cache (namespace
``"tree"``), so GetLibrary right after a restart shows the last known tree at once. A failed
rebuild keeps the previous subtree (a folder whose listing fails keeps its previous
children); a provider that never built shows an empty folder. Rebuilds run at start, every
``browse.tree_refresh_s``, after a provider's change notification (debounced) and when a
subtree is found stale; failed ones are retried with backoff.

``assemble_tree`` turns the party's Requests count, the subtrees, the history entries, the
Wanted count, the played days and the download lists into the ``TreeNode`` list GetLibrary
answers with, with every wire id from one ``wire_ids`` batch.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import re
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, ClassVar, Literal, NamedTuple

from pydantic import BaseModel, Field, ValidationError

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache
from hub.core.clock import Clock
from hub.core.history import HistoryEntry
from hub.core.ids import IdRegistry
from hub.core.models import (
    HUB_PROVIDER,
    PROVIDER_ID_RE,
    Capability,
    Node,
    NodePage,
    PageRequest,
    TreeNode,
)
from hub.core.plays import PlayedDay, day_title, month_title
from hub.core.registry import ProviderRegistry
from hub.core.text import sanitize

REQUESTS_REF = "hub/requests"
SEARCH_HISTORY_REF = "hub/search-history"
WANTED_REF = "hub/wanted"
TESTS_REF = "hub/tests"
PLAYED_REF = "hub/played"
DOWNLOADS_REF = "hub/downloads"
REQUESTS_TITLE = "Requests"  # when [party] playlist_title sanitizes to nothing
SEARCH_HISTORY_TITLE = "Search History"
WANTED_TITLE = "Wanted"
PLAYED_TITLE = "History"
DOWNLOADS_TITLE = "Downloads"
TESTS_TITLE = "Hub tests"

_HISTORY_PREFIX = SEARCH_HISTORY_REF + "/"
_PROVIDER_PREFIX = "hub/provider/"
_PART_PREFIX = "hub/part/"
_PLAYED_PREFIX = PLAYED_REF + "/"
_DOWNLOADS_PREFIX = DOWNLOADS_REF + "/"
_LIST_ID_RE = re.compile(r"[1-9][0-9]{0,17}", re.ASCII)
_MONTH_RE = re.compile(r"\d{4}-\d{2}", re.ASCII)
_DAY_RE = re.compile(r"\d{4}-\d{2}-\d{2}", re.ASCII)
_MAX_PART_DIGITS = 6  # part numbers in refs Engine echoes back; anything longer is garbage

# A configured depth beyond this is clamped (the tree is nested recursively).
MAX_TREE_DEPTH = 32

TREE_NAMESPACE = "tree"

BuildOutcome = Literal["ok", "stale", "failed"]


# --------------------------------------------------------------------------------------
# Hub refs
# --------------------------------------------------------------------------------------


def history_ref(query_norm: str) -> str:
    return _HISTORY_PREFIX + query_norm


def provider_folder_ref(provider_id: str) -> str:
    return _PROVIDER_PREFIX + provider_id


def part_ref(number: int, provider_id: str, key: str) -> str:
    return f"{_PART_PREFIX}{number}/{provider_id}/{key}"


def played_month_ref(month: str) -> str:
    """The History folder of a month (``"2026-10"``)."""
    return _PLAYED_PREFIX + month


def played_day_ref(day: str) -> str:
    """The History playlist of a day (``"2026-10-25"``)."""
    return _PLAYED_PREFIX + day


def download_list_ref(list_id: int) -> str:
    """The Downloads playlist of one ``hub get`` list."""
    return f"{_DOWNLOADS_PREFIX}{list_id}"


class DownloadsEntry(NamedTuple):
    """One list in the Downloads folder."""

    id: int
    name: str
    tracks: int


def _valid_day(value: str) -> bool:
    if not _DAY_RE.fullmatch(value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _valid_pid(value: str) -> bool:
    return bool(PROVIDER_ID_RE.fullmatch(value)) and value != HUB_PROVIDER


def _is_utf8(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


HubRefKind = Literal[
    "requests",
    "history",
    "history_entry",
    "wanted",
    "provider",
    "part",
    "tests",
    "played",
    "played_month",
    "played_day",
    "downloads",
    "download_list",
]


@dataclass(frozen=True)
class HubRef:
    kind: HubRefKind
    query_norm: str | None = None  # history_entry
    provider: str | None = None  # provider, part
    key: str | None = None  # part: the split playlist's provider key
    part: int | None = None  # part: 1-based
    day: str | None = None  # played_month: "YYYY-MM"; played_day: "YYYY-MM-DD"
    list_id: int | None = None  # download_list


def parse_hub_ref(ref: str) -> HubRef | None:
    """What a hub-owned node ref names, or None for anything else (including refs of
    other providers and malformed hub refs)."""
    if ref == REQUESTS_REF:
        return HubRef("requests")
    if ref == SEARCH_HISTORY_REF:
        return HubRef("history")
    if ref == WANTED_REF:
        return HubRef("wanted")
    if ref == TESTS_REF:
        return HubRef("tests")
    if ref == PLAYED_REF:
        return HubRef("played")
    if ref == DOWNLOADS_REF:
        return HubRef("downloads")
    if ref.startswith(_DOWNLOADS_PREFIX):
        number = ref[len(_DOWNLOADS_PREFIX) :]
        return (
            HubRef("download_list", list_id=int(number)) if _LIST_ID_RE.fullmatch(number) else None
        )
    if ref.startswith(_PLAYED_PREFIX):
        period = ref[len(_PLAYED_PREFIX) :]
        if _MONTH_RE.fullmatch(period) and 1 <= int(period[5:]) <= 12:
            return HubRef("played_month", day=period)
        return HubRef("played_day", day=period) if _valid_day(period) else None
    if ref.startswith(_HISTORY_PREFIX):
        query = ref[len(_HISTORY_PREFIX) :]
        return HubRef("history_entry", query_norm=query) if query else None
    if ref.startswith(_PROVIDER_PREFIX):
        pid = ref[len(_PROVIDER_PREFIX) :]
        return HubRef("provider", provider=pid) if _valid_pid(pid) else None
    if ref.startswith(_PART_PREFIX):
        number, sep, rest = ref[len(_PART_PREFIX) :].partition("/")
        pid, sep2, key = rest.partition("/")
        if not (sep and sep2 and _valid_pid(pid)):
            return None
        if not (number.isascii() and number.isdigit()) or number[0] == "0":
            return None
        if len(number) > _MAX_PART_DIGITS:
            return None
        return HubRef("part", provider=pid, key=key, part=int(number))
    return None


def order_providers(provider_ids: Iterable[str], preferred: Sequence[str]) -> list[str]:
    """``preferred`` order first (``browse.provider_order``), then the rest alphabetically."""
    present = list(dict.fromkeys(provider_ids))
    head = [pid for pid in dict.fromkeys(preferred) if pid in present]
    tail = sorted(pid for pid in present if pid not in head)
    return head + tail


# --------------------------------------------------------------------------------------
# Materialized subtrees
# --------------------------------------------------------------------------------------


class SubtreeNode(BaseModel):
    ref: str  # a provider node ref, or a hub part ref
    title: str
    track_count: int | None = None  # rows GetTracks returns for it (capped per list)
    children: list[SubtreeNode] = Field(default_factory=list)


class Subtree(BaseModel):
    """One provider's part of the tree, as built (and persisted)."""

    provider: str
    title: str
    tag: str | None = None
    built_at: float  # clock.time() of the build
    nodes: list[SubtreeNode] = Field(default_factory=list)
    node_count: int = 0
    complete: bool = True  # False when a limit cut it or a folder kept old children


def walk_refs(nodes: Iterable[SubtreeNode]) -> Iterator[str]:
    """Every ref of ``nodes`` and their descendants, in pre-order."""
    for node in nodes:
        yield node.ref
        yield from walk_refs(node.children)


def count_nodes(nodes: Iterable[SubtreeNode]) -> int:
    return sum(1 + count_nodes(node.children) for node in nodes)


def _children_by_ref(subtree: Subtree | None) -> dict[str, list[SubtreeNode]]:
    found: dict[str, list[SubtreeNode]] = {}

    def visit(nodes: list[SubtreeNode]) -> None:
        for node in nodes:
            if node.children:
                found.setdefault(node.ref, node.children)
                visit(node.children)

    if subtree is not None:
        visit(subtree.nodes)
    return found


def _same_content(a: Subtree | None, b: Subtree | None) -> bool:
    if a is None or b is None:
        return a is b
    return (a.title, a.tag, a.nodes) == (b.title, b.tag, b.nodes)


@dataclass(eq=False)
class _Draft:
    """A node while its subtree is being built."""

    ref: str
    key: str
    title: str
    count: int | None = None
    children: list[_Draft | SubtreeNode] = field(default_factory=list)
    parts: list[SubtreeNode] = field(default_factory=list)

    def freeze(self) -> SubtreeNode:
        kids = [c.freeze() if isinstance(c, _Draft) else c for c in self.children]
        return SubtreeNode(
            ref=self.ref, title=self.title, track_count=self.count, children=[*kids, *self.parts]
        )


@dataclass
class _BuildState:
    budget: int  # nodes that may still be placed
    seen: set[str] = field(default_factory=set)
    complete: bool = True
    stale: bool = False
    foreign: int = 0  # nodes the provider returned for another provider (ignored)


@dataclass
class _Job:
    """Scheduling state of one provider's rebuilds."""

    task: asyncio.Task[Any] | None = None  # a build in progress
    timer: asyncio.TimerHandle | None = None  # a scheduled build
    due: float = 0.0  # loop time the timer fires
    again: bool = False  # a rebuild was requested while one was running
    again_delay: float = 0.0
    outcome: BuildOutcome = "failed"
    failures: int = 0  # consecutive failed builds
    followup_next: bool = False  # the next build is a stale follow-up
    was_followup: bool = False

    def active(self) -> bool:
        return self.task is not None and not self.task.done()


class _BuildFailed(Exception):
    """The provider's roots could not be listed (nothing cached either)."""


def _is_folder(node: Node) -> bool:
    return node.kind == "folder" or node.has_children


def _count_of(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


class ProviderTrees:
    """Materialized per-provider subtrees: build, persist, schedule."""

    # Tunables; class attributes so the constructor keeps its documented signature.
    persist_ttl_s: ClassVar[float] = 365 * 24 * 3600.0  # outages keep the last tree
    change_debounce_s: ClassVar[float] = 2.0  # after a provider's change notification
    followup_delay_s: ClassVar[float] = 30.0  # re-read after a build served stale lists
    retry_base_s: ClassVar[float] = 60.0  # first retry after a failed build; doubles
    max_concurrent_browse: ClassVar[int] = 4  # per provider
    build_timeout_s: ClassVar[float] = 900.0

    def __init__(
        self,
        *,
        config: HubConfig,
        registry: ProviderRegistry,
        cache: Cache,
        background: BackgroundTasks,
        clock: Clock,
        log: logging.Logger,
        on_change: Callable[[str], None] | None = None,
    ) -> None:
        self._config = config
        self._registry = registry
        self._cache = cache
        self._background = background
        self._clock = clock
        self._log = log
        self._on_change = on_change
        self._subtrees: dict[str, Subtree] = {}
        self._jobs: dict[str, _Job] = {}
        self._errors: dict[str, str] = {}  # provider -> why its last build failed
        self._closed = False

    # -- reading -------------------------------------------------------------------------

    def subtree(self, provider_id: str) -> Subtree | None:
        return self._subtrees.get(provider_id)

    def folder_providers(self) -> list[str]:
        """Providers that get a top-level folder, in ``browse.provider_order``: every
        running provider, plus providers that are not running (they failed to start, or
        their config is broken) but have a persisted subtree, so a provider outage across a
        restart keeps its playlists browsable. Disabled providers have no folder."""
        running = self._registry.ids()
        skipped = self._registry.skipped()
        broken = [
            pid
            for pid in self._subtrees
            if pid not in running and skipped.get(pid, "disabled") != "disabled"
        ]
        return order_providers([*running, *broken], self._config.browse.provider_order)

    def _running(self, provider_id: str) -> bool:
        return self._registry.get(provider_id) is not None

    def title(self, provider_id: str) -> str:
        if self._running(provider_id):
            return self._registry.title(provider_id)
        subtree = self._subtrees.get(provider_id)
        return subtree.title if subtree is not None else provider_id

    def tag(self, provider_id: str) -> str | None:
        if self._running(provider_id):
            return self._registry.tag(provider_id)
        subtree = self._subtrees.get(provider_id)
        return subtree.tag if subtree is not None else None

    def node_refs(self, provider_id: str) -> list[str]:
        subtree = self._subtrees.get(provider_id)
        return [] if subtree is None else list(walk_refs(subtree.nodes))

    def info(self) -> dict[str, dict[str, Any]]:
        """``{provider: {"built_at", "nodes"}}`` for /health."""
        out: dict[str, dict[str, Any]] = {}
        for pid in self.folder_providers():
            subtree = self._subtrees.get(pid)
            built = None
            if subtree is not None:
                built = datetime.fromtimestamp(subtree.built_at, UTC).isoformat()
            out[pid] = {
                "built_at": built,
                "nodes": subtree.node_count if subtree is not None else 0,
            }
        return out

    # -- persistence ---------------------------------------------------------------------

    async def load(self) -> None:
        """Read the persisted subtrees (the last known tree). Unreadable ones are skipped."""
        try:
            keys = await self._cache.keys(TREE_NAMESPACE)
        except Exception as exc:
            self._log.warning("could not list the persisted trees (%s)", type(exc).__name__)
            return
        for pid in sorted(keys):
            if not _valid_pid(pid) or pid in self._subtrees:
                continue
            try:
                entry = await self._cache.get_entry(TREE_NAMESPACE, pid)
                if entry is None:
                    continue
                subtree = Subtree.model_validate(entry.value)
            except (ValidationError, ValueError, TypeError) as exc:
                self._log.warning(
                    "persisted tree of %r is unreadable (%s)", pid, type(exc).__name__
                )
                continue
            except Exception as exc:
                self._log.warning("could not read the tree of %r (%s)", pid, type(exc).__name__)
                continue
            if subtree.provider == pid:
                self._subtrees[pid] = subtree

    async def _persist(self, subtree: Subtree) -> None:
        try:
            await self._cache.set(
                TREE_NAMESPACE,
                subtree.provider,
                subtree.model_dump(mode="json"),
                ttl_s=self.persist_ttl_s,
                stale_s=self.persist_ttl_s,
            )
        except Exception as exc:
            self._log.warning(
                "could not persist the tree of %r (%s)", subtree.provider, type(exc).__name__
            )

    # -- scheduling ----------------------------------------------------------------------

    def _buildable(self, provider_id: str) -> bool:
        return self._registry.has(provider_id, Capability.BROWSE)

    def rebuild_all(self) -> None:
        """Rebuild every running provider's subtree soon (at start, periodically)."""
        for pid in self._registry.ids():
            self.request_rebuild(pid)

    def check_stale(self) -> None:
        """Rebuild running providers whose subtree is older than ``browse.tree_refresh_s``
        (or missing), unless a build is already running or scheduled."""
        if self._closed:
            return
        max_age = max(1.0, float(self._config.browse.tree_refresh_s))
        now = self._clock.time()
        for pid in self._registry.ids():
            if not self._buildable(pid):
                continue
            job = self._jobs.get(pid)
            if job is not None and (job.active() or job.timer is not None):
                continue
            subtree = self._subtrees.get(pid)
            if subtree is None or now - subtree.built_at >= max_age:
                self.request_rebuild(pid)

    def request_rebuild(self, provider_id: str, delay_s: float = 0.0) -> None:
        """Rebuild ``provider_id`` after ``delay_s`` (real) seconds. Requests coalesce: an
        earlier scheduled build absorbs a later one, and a request during a build runs one
        more build after it."""
        if self._closed or not self._buildable(provider_id):
            return
        job = self._jobs.setdefault(provider_id, _Job())
        delay_s = max(0.0, delay_s)
        if job.active():
            job.again_delay = min(job.again_delay, delay_s) if job.again else delay_s
            job.again = True
            return
        self._arm(provider_id, delay_s)

    def _arm(self, provider_id: str, delay_s: float) -> None:
        if self._closed:
            return
        job = self._jobs.setdefault(provider_id, _Job())
        loop = asyncio.get_running_loop()
        due = loop.time() + delay_s
        if job.timer is not None:
            if job.due <= due:
                return  # an earlier build is already scheduled
            job.timer.cancel()
        job.due = due
        job.timer = loop.call_later(delay_s, self._start, provider_id)

    def _start(self, provider_id: str) -> None:
        job = self._jobs.setdefault(provider_id, _Job())
        job.timer = None
        if self._closed:
            return
        if job.active():
            job.again = True
            return
        try:
            task = self._background.spawn(
                self._run(provider_id),
                name=f"tree rebuild {provider_id}",
                timeout=self.build_timeout_s,
            )
        except Exception:
            self._log.exception("could not start the tree rebuild of %r", provider_id)
            return
        job.task = task
        task.add_done_callback(functools.partial(self._finished, provider_id))

    async def _run(self, provider_id: str) -> None:
        job = self._jobs[provider_id]
        job.was_followup, job.followup_next = job.followup_next, False
        job.outcome = "failed"  # stays so if the build times out or is cancelled
        job.outcome = await self._build_once(provider_id)

    def _finished(self, provider_id: str, task: asyncio.Task[Any]) -> None:
        job = self._jobs.get(provider_id)
        if job is None or job.task is not task:
            return
        job.task = None
        if self._closed:
            return
        if job.again:
            job.again = False
            self._arm(provider_id, job.again_delay)
            return
        if task.cancelled():
            return
        if job.outcome == "failed":
            job.failures += 1
            self._arm(provider_id, self._retry_delay(job.failures))
            return
        job.failures = 0
        if job.outcome == "stale" and not job.was_followup:
            # Some lists came from a stale cache entry whose refresh is running now:
            # read them again once it has landed.
            job.followup_next = True
            self._arm(provider_id, self.followup_delay_s)

    def _retry_delay(self, failures: int) -> float:
        cap = max(self.retry_base_s, float(self._config.browse.tree_refresh_s))
        return min(self.retry_base_s * 2.0 ** min(failures - 1, 20), cap)

    async def wait_idle(self, timeout: float = 5.0) -> None:
        """Wait until no build is running or scheduled to start within ``timeout``
        seconds (``TimeoutError`` if that takes longer). Builds scheduled further out, such
        as retries with backoff, are not waited for. For tests and diagnostics."""
        loop = asyncio.get_running_loop()
        horizon = loop.time() + timeout
        async with asyncio.timeout(timeout):
            while True:
                tasks = [job.task for job in self._jobs.values() if job.task and job.active()]
                if tasks:
                    await asyncio.wait(tasks)
                    continue
                soon = [
                    job.due
                    for job in self._jobs.values()
                    if job.timer is not None and job.due <= horizon
                ]
                if not soon:
                    return
                await asyncio.sleep(max(0.0, min(soon) - loop.time()) + 0.001)

    def close(self) -> None:
        """Cancel scheduled and running builds; no new ones start."""
        self._closed = True
        for job in self._jobs.values():
            if job.timer is not None:
                job.timer.cancel()
                job.timer = None
            if job.task is not None and not job.task.done():
                job.task.cancel()

    # -- building ------------------------------------------------------------------------

    async def _build_once(self, provider_id: str) -> BuildOutcome:
        previous = self._subtrees.get(provider_id)
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            subtree, stale = await self._build(provider_id, previous)
        except _BuildFailed as exc:
            reason = str(exc) or "failed"
            if self._errors.get(provider_id) != reason:
                self._log.warning(
                    "tree of %r not rebuilt (%s); keeping the previous one", provider_id, reason
                )
            self._errors[provider_id] = reason
            return "failed"
        except Exception:
            self._log.exception("tree of %r: rebuild failed; keeping the previous one", provider_id)
            self._errors[provider_id] = "unexpected error"
            return "failed"
        self._errors.pop(provider_id, None)
        changed = not _same_content(previous, subtree)
        self._subtrees[provider_id] = subtree
        await self._persist(subtree)
        self._log.info(
            "tree of %r: %d nodes in %.2f s%s%s",
            provider_id,
            subtree.node_count,
            loop.time() - started,
            "" if subtree.complete else " (incomplete)",
            " (changed)" if changed else "",
        )
        if changed and self._on_change is not None:
            try:
                self._on_change(provider_id)
            except Exception:
                self._log.exception("tree change listener failed for %r", provider_id)
        return "stale" if stale else "ok"

    async def _build(self, pid: str, previous: Subtree | None) -> tuple[Subtree, bool]:
        cfg = self._config.browse
        max_depth = max(1, min(cfg.max_tree_depth, MAX_TREE_DEPTH))
        roots = await self._registry.browse_roots(pid, budget_s=None)
        if not roots.has_value or roots.value is None:
            raise _BuildFailed(f"roots: {roots.error or roots.state}")
        state = _BuildState(budget=max(0, cfg.max_tree_nodes_per_provider))
        state.stale = roots.state == "stale"
        kept = _children_by_ref(previous)
        top: list[_Draft] = []
        level: list[tuple[Node, _Draft]] = []
        for node in roots.value:
            draft = self._place(pid, node, state)
            if draft is not None:
                top.append(draft)
                level.append((node, draft))
        semaphore = asyncio.Semaphore(max(1, self.max_concurrent_browse))
        depth = 1
        while level and depth < max_depth:
            folders = [(node, draft) for node, draft in level if _is_folder(node)]
            pages = await asyncio.gather(
                *(self._list_folder(pid, node, semaphore) for node, _ in folders)
            )
            next_level: list[tuple[Node, _Draft]] = []
            for (_node, draft), page in zip(folders, pages, strict=True):
                if page is None:
                    # Keep what the previous build found here rather than dropping it
                    # (unless that would list a node twice).
                    old = kept.get(draft.ref, [])
                    old_refs = list(walk_refs(old))
                    if old and state.seen.isdisjoint(old_refs):
                        draft.children.extend(old)
                        state.seen.update(old_refs)
                        state.budget = max(0, state.budget - len(old_refs))
                    state.complete = False
                    continue
                if draft.count is None and not draft.parts and page.total_tracks:
                    # A folder's own tracks, when its node did not say (a folder with
                    # none keeps no count rather than showing 0).
                    self._set_count(pid, draft, page.total_tracks, state)
                for child in page.nodes:
                    child_draft = self._place(pid, child, state)
                    if child_draft is not None:
                        draft.children.append(child_draft)
                        next_level.append((child, child_draft))
            level = next_level
            depth += 1
        if state.foreign:
            self._log.warning(
                "tree of %r: ignored %d node(s) that name another provider", pid, state.foreign
            )
        nodes = [draft.freeze() for draft in top]
        subtree = Subtree(
            provider=pid,
            title=self._registry.title(pid),
            tag=self._registry.tag(pid),
            built_at=self._clock.time(),
            nodes=nodes,
            node_count=count_nodes(nodes),
            complete=state.complete,
        )
        return subtree, state.stale

    async def _list_folder(
        self, pid: str, node: Node, semaphore: asyncio.Semaphore
    ) -> NodePage | None:
        limit = max(1, self._config.browse.max_tracks_per_list)
        try:
            async with semaphore:
                result = await self._registry.browse(
                    pid, node.key, PageRequest(offset=0, limit=limit), budget_s=None
                )
        except Exception:
            self._log.exception("tree of %r: listing %r failed", pid, node.key)
            return None
        if not result.has_value or result.value is None:
            self._log.info(
                "tree of %r: could not list %r (%s)", pid, node.key, result.error or result.state
            )
            return None
        return result.value

    def _place(self, pid: str, node: Node, state: _BuildState) -> _Draft | None:
        """A draft for ``node`` if it may join the tree (its own provider's, not seen yet,
        storable, within the node budget)."""
        if node.provider != pid:
            state.foreign += 1
            return None
        ref = node.ref
        if ref in state.seen:
            return None
        if not _is_utf8(ref):
            self._log.warning("tree of %r: ignoring a node whose key is not valid text", pid)
            return None
        if state.budget <= 0:
            state.complete = False
            return None
        state.seen.add(ref)
        state.budget -= 1
        title = sanitize(node.title) or sanitize(node.key) or "?"
        draft = _Draft(ref=ref, key=node.key, title=title)
        self._set_count(pid, draft, node.track_count, state)
        return draft

    def _set_count(self, pid: str, draft: _Draft, count: int | None, state: _BuildState) -> None:
        """Record a node's track count, capped at what one list holds, and split a node
        holding more than that into numbered parts when ``split_large_playlists``."""
        known = _count_of(count)
        if known is None:
            return
        cfg = self._config.browse
        per_list = max(1, cfg.max_tracks_per_list)
        draft.count = min(known, per_list)
        if not cfg.split_large_playlists or known <= per_list:
            return
        total = math.ceil(known / per_list)
        for number in range(1, total + 1):
            if state.budget <= 0:
                state.complete = False
                break
            ref = part_ref(number, pid, draft.key)
            if ref in state.seen:
                continue
            state.seen.add(ref)
            state.budget -= 1
            draft.parts.append(
                SubtreeNode(
                    ref=ref,
                    title=f"{draft.title} ({number}/{total})",
                    track_count=min(per_list, known - (number - 1) * per_list),
                )
            )


# --------------------------------------------------------------------------------------
# Assembling the GetLibrary answer
# --------------------------------------------------------------------------------------


def _tree_nodes(nodes: Sequence[SubtreeNode], wire: dict[str, str]) -> list[TreeNode]:
    out: list[TreeNode] = []
    for node in nodes:
        wire_id = wire.get(node.ref)
        if wire_id is None:
            continue  # not storable as a wire id; never shown
        out.append(
            TreeNode(
                wire_id=wire_id,
                title=node.title,
                track_count=node.track_count,
                children=_tree_nodes(node.children, wire),
            )
        )
    return out


async def assemble_tree(
    *,
    ids: IdRegistry,
    providers: Sequence[tuple[str, str, Subtree | None]],
    history: Sequence[HistoryEntry],
    wanted_count: int,
    max_tracks_per_list: int,
    tests: int | None = None,
    played: Sequence[PlayedDay] | None = None,
    downloads: Sequence[DownloadsEntry] = (),
    requests: tuple[str, int] | None = None,
) -> list[TreeNode]:
    """The top-level GetLibrary entries: when ``requests`` is ``(title, count)`` (party
    mode), the Requests playlist first; then Search History (one playlist per entry, in the
    order given, newest first), Wanted, then, when ``played`` is not None, History (one
    folder per month, one playlist per day, in the order given, newest first), then, when
    there are ``downloads``, Downloads (one playlist per list, in the order given), then one
    folder per ``(provider id, title, subtree)`` in the order given, then, when ``tests``
    is not None, the "Hub tests" playlist of that many tracks. Every wire id comes from one
    ``wire_ids`` batch."""
    cap = max(0, max_tracks_per_list)
    entries = [e for e in history if e.query_norm and _is_utf8(e.query_norm)]
    refs: list[str] = [REQUESTS_REF] if requests is not None else []
    refs.extend([SEARCH_HISTORY_REF, *(history_ref(e.query_norm) for e in entries)])
    refs.append(WANTED_REF)
    months: dict[str, list[PlayedDay]] = {}
    if played is not None:
        for entry in played:
            if _valid_day(entry.day):
                months.setdefault(entry.day[:7], []).append(entry)
        refs.append(PLAYED_REF)
        for month, days in months.items():
            refs.append(played_month_ref(month))
            refs.extend(played_day_ref(d.day) for d in days)
    if downloads:
        refs.append(DOWNLOADS_REF)
        refs.extend(download_list_ref(entry.id) for entry in downloads)
    for pid, _title, subtree in providers:
        refs.append(provider_folder_ref(pid))
        if subtree is not None:
            refs.extend(ref for ref in walk_refs(subtree.nodes) if _is_utf8(ref))
    if tests is not None:
        refs.append(TESTS_REF)
    wire = dict(zip(refs, await ids.wire_ids("node", refs), strict=True))
    history_node = TreeNode(
        wire_id=wire[SEARCH_HISTORY_REF],
        title=SEARCH_HISTORY_TITLE,
        children=[
            TreeNode(
                wire_id=wire[history_ref(e.query_norm)],
                title=sanitize(e.query_text) or sanitize(e.query_norm) or "?",
                # Distinct refs: the list shows each track once.
                track_count=min(len(set(e.track_refs)), cap),
            )
            for e in entries
        ],
    )
    wanted_node = TreeNode(
        wire_id=wire[WANTED_REF], title=WANTED_TITLE, track_count=min(max(0, wanted_count), cap)
    )
    folders = [
        TreeNode(
            wire_id=wire[provider_folder_ref(pid)],
            title=sanitize(title) or pid,
            children=[] if subtree is None else _tree_nodes(subtree.nodes, wire),
        )
        for pid, title, subtree in providers
    ]
    nodes: list[TreeNode] = []
    if requests is not None:
        # First: what the dance floor asked for is what the DJ looks for during a party.
        title, count = requests
        nodes.append(
            TreeNode(
                wire_id=wire[REQUESTS_REF],
                title=sanitize(title) or REQUESTS_TITLE,
                track_count=min(max(0, count), cap),
            )
        )
    nodes.extend([history_node, wanted_node])
    if played is not None:
        nodes.append(
            TreeNode(
                wire_id=wire[PLAYED_REF],
                title=PLAYED_TITLE,
                children=[
                    TreeNode(
                        wire_id=wire[played_month_ref(month)],
                        title=month_title(month),
                        children=[
                            TreeNode(
                                wire_id=wire[played_day_ref(d.day)],
                                title=day_title(d.day),
                                track_count=min(max(0, d.tracks), cap),
                            )
                            for d in days
                        ],
                    )
                    for month, days in months.items()
                ],
            )
        )
    if downloads:
        nodes.append(
            TreeNode(
                wire_id=wire[DOWNLOADS_REF],
                title=DOWNLOADS_TITLE,
                children=[
                    TreeNode(
                        wire_id=wire[download_list_ref(entry.id)],
                        title=sanitize(entry.name) or f"List {entry.id}",
                        track_count=min(max(0, entry.tracks), cap),
                    )
                    for entry in downloads
                ],
            )
        )
    nodes.extend(folders)
    if tests is not None:
        nodes.append(TreeNode(wire_id=wire[TESTS_REF], title=TESTS_TITLE, track_count=tests))
    return nodes
