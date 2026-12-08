"""The hub core service: ``HubCore`` implements ``CoreAPI`` for the Engine-facing edge (the
loopback bridge the Go ``hub-edge`` calls, ``hub/bridge``).

It ties the core together: the materialized library tree (``core/tree.py``), list and
search rows (``core/display.py``), artwork thumbnails (``core/artwork.py``), blob tokens
for GetTrack and the media endpoint, Wanted, History (``core/plays.py``), the Downloads of
``hub get`` (``core/downloads.py``), and the change feed (``core/changes.py``).

Party mode (``hub/party``, docs/party.md) plugs in through ``set_party``: the party's
``RequestsSource`` becomes the Requests playlist, first in the tree, its rows in queue
order with the party's text before each row's own comment, and every load is reported to
it. ``HubCore`` is the party's ``PartyCore``: a request goes into the catalog and to the
resolvers (``party_acquire``: ready at once, or on Wanted with its acquisition queued), and
acquisition results refresh the Requests list. A failing or slow party never fails or
holds up a player's call.

Every call answers within its budget from what is cached or already known. Provider calls
that overrun keep going in the background (the registry and the artwork service own them)
and land in the caches for the next call. Wire ids come from ``IdRegistry`` only, so they
stay stable across restarts, re-sorts and provider outages.

Engine's own semantics apply where the edge passes Engine's values through: playlist
``""`` / ``"0"`` is the collection (``browse.collection``), filter values carry keys as
decimal key indexes and BPMs as rounded integers (``core/engine_values.py``), and the
browse columns answer in the same form.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import secrets
import sqlite3
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, ClassVar, Literal, Protocol, TypeVar

from hub import __version__
from hub.config import EaasConfig, HubConfig
from hub.core import testtracks
from hub.core.api import (
    ArtworkNotReady,
    ChangeBatch,
    ChangeSubscription,
    TrackUnavailable,
    UnknownId,
)
from hub.core.artwork import ArtworkService, artwork_key
from hub.core.background import BackgroundTasks, SingleFlight
from hub.core.cache import Cache
from hub.core.catalog import Catalog
from hub.core.changes import ChangeBroadcaster
from hub.core.clock import Clock
from hub.core.display import (
    artwork_digest,
    display_comment,
    parse_artwork_id,
    parsed_key,
    sort_tracks,
    track_view,
)
from hub.core.downloads import DownloadManager
from hub.core.engine_values import (
    engine_filters,
    filter_key,
    key_index,
    parse_bpm_value,
    round_bpm,
    unsatisfiable,
)
from hub.core.history import SearchHistory
from hub.core.ids import IdRegistry
from hub.core.index import TrackIndex
from hub.core.models import (
    HUB_PROVIDER,
    FilterField,
    LibraryInfo,
    MediaInfo,
    PageRequest,
    SearchFilterOptions,
    SortSpec,
    Track,
    TrackBlobInfo,
    TrackDetail,
    TrackFilter,
    TrackView,
    TreeNode,
    node_ref,
    split_node_ref,
)
from hub.core.musickeys import MusicalKey, parse_key
from hub.core.performance import (
    AnalysisResult,
    PerformanceStore,
    PerformanceUpdate,
    PlayerAnalysis,
    StoredPerformance,
    WriteResult,
    apply_analysis,
    audio_identity,
    is_placeholder,
)
from hub.core.plays import PlayHistory
from hub.core.registry import ProviderRegistry
from hub.core.search import SEARCH_CONTEXT_PREFIX, SearchResult, apply_filters
from hub.core.sources import TrackSources
from hub.core.text import normalize_query, sanitize, strip_accents
from hub.core.trackmeta import MatchedMetadata, TrackMetadata, apply_metadata
from hub.core.tree import (
    REQUESTS_REF,
    REQUESTS_TITLE,
    WANTED_REF,
    ProviderTrees,
    assemble_tree,
    history_ref,
    parse_hub_ref,
    played_day_ref,
)
from hub.core.wanted import WantedList, WantedStatus
from hub.party.models import Availability, PlayerRow, RequestsSource
from hub.providers.base import PerformanceSource, ProviderError, ProviderPerformance
from hub.resolve.base import (
    AUDIO_EXTENSIONS,
    MIME_TYPES,
    SOURCE_OWNER_KEY,
    AudioSource,
    served_by,
)
from hub.resolve.chain import PrepareOutcome
from hub.resolve.wavstream import RESOLVER_ID as STREAM_RESOLVER_ID
from hub.resolve.wavstream import StreamOnLoad
from hub.storage.db import Database

T = TypeVar("T")

# Blob tokens are secrets.token_urlsafe(16) (22 characters); anything else Engine sends is
# rejected before it reaches the database.
TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{8,64}", re.ASCII)
UINT32_MAX = 0xFFFFFFFF
DEFAULT_BLOB_URL_TEMPLATE = EaasConfig().blob_url_template
# The playlist ids Engine sends for its collection view (GetTracks with no list), and the
# id a content change for the collection carries.
COLLECTION_IDS = frozenset({"", "0"})
COLLECTION_ID = "0"
_KV_NAMESPACE = "core"
# Local tracks are their own audio source; "cache" only serves what another resolver
# acquired (TrackSources).
_LOCAL_PROVIDER = "local"
# Thumbnails still being made whose lists wait for a refresh, at most (_await_thumbnails).
_MAX_AWAITED_THUMBNAILS = 4096
_CACHE_RESOLVER = "cache"

_FACET_FIELDS: tuple[FilterField, ...] = ("genre", "artist", "album", "bpm", "key")
_FACET_LIMIT = 500
_MAX_NOTE_CHARS = 240
_READ_CHUNK = 500  # bound parameters per IN (...) list
# The party's text in a Requests row's comment column, at most (guests' names and
# messages are in it; the row's own comment follows).
_MAX_PARTY_COMMENT_CHARS = 200
_PARTY_SEPARATOR = " · "
# Bidirectional embeddings, overrides and isolates: in a guest's name they would reverse
# the rest of the row's comment on the player's screen.
_BIDI_CONTROL_RE = re.compile("[\u202a-\u202e\u2066-\u2069]")
# Wanted's statuses as the party shows a request's audio.
_AVAILABILITY_OF: dict[str, Literal["ready", "fetching", "failed"]] = {
    "wanted": "fetching",
    "preparing": "fetching",
    "failed": "failed",
    "resolved": "ready",
}

Hit = tuple[str, AudioSource]


class SearchService(Protocol):
    """What the core needs from ``hub.core.search.SearchEngine``."""

    def add_listener(self, callback: Callable[[str], None]) -> None: ...

    async def search(
        self,
        text: str,
        *,
        limit: int | None = None,
        filters: Sequence[TrackFilter] = (),
        budget_s: float | None = None,
    ) -> SearchResult: ...

    async def cached(self, query_norm: str) -> SearchResult | None: ...


class ResolverService(Protocol):
    """What the core needs from ``hub.resolve.chain.ResolverChain``. Phase-2 extras
    (``eager``, ``stats``, ``requeue_due``) are used when the chain has them."""

    def ids(self) -> list[str]: ...

    async def resolve(self, track: Track, *, budget_s: float) -> Hit | None: ...

    async def reopen(self, resolver_id: str, locator: dict[str, Any]) -> AudioSource | None: ...

    def enqueue_prepare(self, track: Track) -> bool: ...


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------


def _is_utf8(text: str) -> bool:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _list_of(context: str | None) -> str | None:
    """The node ref of the list a catalog context names (a search: its history entry)."""
    if not context:
        return None
    if context.startswith(SEARCH_CONTEXT_PREFIX):
        return history_ref(context.removeprefix(SEARCH_CONTEXT_PREFIX))
    return context


def _dedupe(tracks: Iterable[Track]) -> list[Track]:
    """First occurrence of each ref: one wire id must never name two rows of a list."""
    seen: set[str] = set()
    out: list[Track] = []
    for track in tracks:
        if track.ref not in seen:
            seen.add(track.ref)
            out.append(track)
    return out


def _text_values(values: Iterable[str | None], limit: int = _FACET_LIMIT) -> list[str]:
    """Distinct non-empty values, one spelling per case-insensitive group, sorted case-
    and accent-insensitively (like the index's browse columns)."""
    best: dict[str, str] = {}
    for raw in values:
        value = sanitize(raw)
        if not value:
            continue
        folded = value.casefold()
        current = best.get(folded)
        if current is None or value < current:
            best[folded] = value
    order = sorted(best, key=lambda f: (strip_accents(f), f))
    return [best[f] for f in order[:limit]]


def matches_filters(track: Track, filters: Sequence[TrackFilter]) -> bool:
    """The browse-column filter rules of ``TrackIndex.filter``: AND across filters, OR
    within one; genre, album and artist case-insensitive, BPM rounded as Engine DJ rounds
    it, keys as Engine's key index or in any spelling. Used only when
    ``search.apply_filters`` fails."""
    for f in filters:
        values = [v for v in f.values if isinstance(v, str)]
        if f.field == "key":
            key = parsed_key(track)
            wanted_keys = {k.camelot for k in map(filter_key, values) if k is not None}
            if key is None or key.camelot not in wanted_keys:
                return False
        elif f.field == "bpm":
            bpms = {b for b in map(parse_bpm_value, values) if b is not None}
            if round_bpm(track.bpm) not in bpms:
                return False
        else:
            wanted = {sanitize(v).casefold() for v in values} - {""}
            if f.field == "artist":
                have = {sanitize(a).casefold() for a in track.artists}
            else:
                raw = track.genre if f.field == "genre" else track.album
                have = {sanitize(raw).casefold()} - {""}
            if not have & wanted:
                return False
    return True


def _as_uuid(value: object) -> str | None:
    """``value`` as a lowercase hyphenated UUID (Engine's track ids need that form), or
    None when it is not one."""
    if not isinstance(value, str) or len(value.strip()) != 36:
        return None
    try:
        return str(uuid.UUID(value.strip()))
    except ValueError:
        return None


def _budget(deadline_ms: int, budget_s: float | None) -> float:
    """The core's own deadline, cut to the caller's budget when that is shorter: the
    edge's budget is the time it can still wait, never a reason to wait longer."""
    own = max(0.0, deadline_ms / 1000)
    return own if budget_s is None else max(0.0, min(own, budget_s))


def _shape(nodes: Sequence[TreeNode]) -> list[Any]:
    """The tree as players see it: ids, titles, list types and children, no counts."""
    return [(n.wire_id, n.title, n.smart, _shape(n.children)) for n in nodes]


def _camelot_order(key: MusicalKey) -> tuple[int, int]:
    return key.number, 0 if key.minor else 1


def _with_party_comment(party: str | None, own: str | None) -> str | None:
    """A Requests row's comment column: the party's text ("NEXT · 3 votes · Anna"), then
    the row's own comment ("[SP] ← YT"). Both sanitized: guests wrote part of it."""
    head = sanitize(_BIDI_CONTROL_RE.sub("", party or ""), max_len=_MAX_PARTY_COMMENT_CHARS)
    tail = sanitize(own)
    if head and tail:
        return f"{head}{_PARTY_SEPARATOR}{tail}"
    return head or tail or None


def _party_comments(rows: Iterable[object]) -> dict[str, str]:
    """``ref -> party text`` of the Requests rows that carry one (first row per ref)."""
    out: dict[str, str] = {}
    for row in rows:
        ref, comment = getattr(row, "ref", None), getattr(row, "comment", None)
        if isinstance(ref, str) and isinstance(comment, str) and comment and ref not in out:
            out[ref] = comment
    return out


class HubCore:
    """``CoreAPI`` implementation. ``start()`` after the registry and the resolver chain
    have started; ``stop()`` before them. The components passed in are owned by the
    caller; HubCore only stops the jobs it started itself."""

    # Tunables; class attributes so the constructor keeps its documented signature.
    tree_wait_s: ClassVar[float] = 1.0  # GetLibrary waits this long for a fresh snapshot
    snapshot_debounce_s: ClassVar[float] = 0.05  # changes closer than this share a rebuild
    browse_reserve_s: ClassVar[float] = 0.2  # budget kept for ids, catalog and rows
    artwork_reserve_s: ClassVar[float] = 0.05
    eager_reserve_s: ClassVar[float] = 0.3  # GetTrack: kept for the Wanted path
    # The resolver chain keeps its own budgets; past budget + this the core stops waiting.
    resolve_grace_s: ClassVar[float] = 0.25
    health_interval_s: ClassVar[float] = 60.0
    requeue_interval_s: ClassVar[float] = 60.0
    maintenance_interval_s: ClassVar[float] = 3600.0
    blob_cache_size: ClassVar[int] = 256
    touch_interval_s: ClassVar[float] = 60.0  # last_used_at is written at most this often
    max_event_payload: ClassVar[int] = 8 * 1024 * 1024
    keep_engine_events: ClassVar[int] = 10_000
    history_recheck_s: ClassVar[tuple[float, ...]] = (1.0, 5.0)  # after each search
    # Audio sources recorded closer together than this share one content change.
    rows_debounce_s: ClassVar[float] = 1.0
    test_tracks_poll_s: ClassVar[float] = 5.0  # how soon "hub test-m4a" shows up
    # Party mode: a call into the party (its count, its rows, a load) is waited for this
    # long at most; a load it is told about keeps going in the background past it.
    party_timeout_s: ClassVar[float] = 1.0
    # A guest's request asks the resolvers this long at most (the guest page waits).
    party_resolve_s: ClassVar[float] = 1.5

    def __init__(
        self,
        *,
        config: HubConfig,
        db: Database,
        ids: IdRegistry,
        catalog: Catalog,
        cache: Cache,
        index: TrackIndex,
        registry: ProviderRegistry,
        resolvers: ResolverService,
        artwork: ArtworkService,
        search: SearchService,
        history: SearchHistory,
        wanted: WantedList,
        background: BackgroundTasks,
        clock: Clock,
        log: logging.Logger,
        streamer: StreamOnLoad | None = None,
    ) -> None:
        """``streamer``: stream on load (``resolve.stream_on_load``); None turns it off."""
        self._config = config
        self._db = db
        self._ids = ids
        self._catalog = catalog
        self._cache = cache
        self._index = index
        self._registry = registry
        self._resolvers = resolvers
        self._artwork = artwork
        self._search = search
        self._history = history
        self._wanted = wanted
        self._background = background
        self._clock = clock
        self._log = log
        self._trees = ProviderTrees(
            config=config,
            registry=registry,
            cache=cache,
            background=background,
            clock=clock,
            log=log.getChild("tree"),
            on_change=self._on_tree_changed,
        )
        self._changes = ChangeBroadcaster()
        self._state: Literal["new", "running", "stopped"] = "new"
        self._jobs: list[asyncio.Task[Any]] = []
        # The GetLibrary snapshot: rebuilt when _tree_gen moves past _snapshot_gen.
        self._snapshot: list[TreeNode] | None = None
        self._snapshot_gen = -1
        self._tree_gen = 0
        self._snapshot_flight = SingleFlight()
        self._snapshot_job: asyncio.Task[Any] | None = None
        self._rechecks: dict[float, asyncio.TimerHandle] = {}
        # True once the search engine announces its Search History records itself.
        self._history_events = False
        # Provider lists answered empty because their fetch was still running: each
        # waits for it in the background and announces the list when it lands.
        self._list_waiters: set[tuple[str, str, int, int]] = set()
        # Blob tokens: token -> (resolver id, source), and the token issued per source.
        self._blobs: OrderedDict[str, Hit] = OrderedDict()
        self._blob_tokens: OrderedDict[tuple[str, str, str, int, str], str] = OrderedDict()
        self._blob_lock = asyncio.Lock()
        self._touched: dict[str, float] = {}
        self._warned: set[str] = set()
        self._library_uuid: str | None = None
        self._uuid_lock = asyncio.Lock()
        self._streamer = streamer
        if streamer is not None:
            streamer.set_listener(self._on_stream_result)
        self._sources = TrackSources(db, clock)
        self._metadata = TrackMetadata(db, clock)  # a match's BPM and key (trackmeta)
        # What players write back (core/performance.py): grids, waveforms, cues, analysis.
        self._performance = PerformanceStore(db, clock, log.getChild("performance"))
        # The tracks players loaded, per day (core/plays.py): the History folder.
        self._plays = PlayHistory(db, clock, config.history)
        # hub get (core/downloads.py): the Downloads folder.
        self._downloads = DownloadManager(
            config=config,
            db=db,
            ids=ids,
            catalog=catalog,
            registry=registry,
            resolvers=resolvers,
            wanted=wanted,
            clock=clock,
            log=log.getChild("downloads"),
            on_tree_changed=self._mark_tree_dirty,
            on_list_changed=self._lists_changed,
            on_wanted_changed=self._wanted_changed,
            on_source=self._note_source,
        )
        # Tracks whose audio source changed, announced together (_rows_changed), and
        # lists whose thumbnails landed after they were served (_lists_changed).
        self._changed_rows: set[str] = set()
        self._changed_lists: set[str] = set()
        # Thumbnails still being made: artwork key -> the lists served without them, and
        # the tracks the edge asked for them by id (_await_thumbnails).
        self._art_lists: dict[str, set[str]] = {}
        self._art_rows: dict[str, set[str]] = {}
        self._rows_timer: asyncio.TimerHandle | None = None
        # The registered hub test files (testtracks.fingerprint), polled.
        self._test_files: tuple[tuple[str, int, int], ...] = ()
        # Party mode (set_party): the Requests playlist's rows, and its title.
        self._party: RequestsSource | None = None
        # Refs the party asked for or listed: only their outcomes refresh its list.
        self._party_refs: set[str] = set()
        self._party_title = REQUESTS_TITLE

    @property
    def trees(self) -> ProviderTrees:
        return self._trees

    @property
    def downloads(self) -> DownloadManager:
        """``hub get``: lists fetched into the audio cache (the Downloads folder)."""
        return self._downloads

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        """Load the persisted trees, start building fresh ones in the background, register
        for change notifications and start the periodic jobs. Returns quickly."""
        if self._state != "new":
            return
        await self._trees.load()
        self._state = "running"
        self._registry.add_change_listener(self._on_provider_changed)
        self._artwork.add_listener(self._on_thumbnail)
        try:
            self._search.add_listener(self._on_search_changed)
        except Exception:
            self._log.exception("could not subscribe to late search results")
        add_history_listener = getattr(self._search, "add_history_listener", None)
        if callable(add_history_listener):
            try:
                add_history_listener(self._mark_tree_dirty)
                self._history_events = True
            except Exception:
                self._log.exception("could not subscribe to Search History records")
        self._trees.rebuild_all()
        bg = self._background
        refresh_s = max(1.0, float(self._config.browse.tree_refresh_s))
        self._jobs = [
            bg.every(
                refresh_s, self._refresh_trees, name="tree refresh", initial_delay_s=refresh_s
            ),
            bg.every(
                self.maintenance_interval_s,
                self._maintenance,
                name="cache and artwork gc",
                initial_delay_s=self.maintenance_interval_s,
            ),
            bg.every(self.health_interval_s, self._refresh_health, name="provider health"),
            bg.every(self.test_tracks_poll_s, self._check_test_tracks, name="hub test files"),
        ]
        if callable(getattr(self._resolvers, "requeue_due", None)):
            self._jobs.append(
                bg.every(self.requeue_interval_s, self._requeue, name="prepare retries")
            )
        try:
            await self._downloads.start()  # lists a previous run left unfinished
        except Exception:
            self._log.exception("could not continue the unfinished downloads")
        self._mark_tree_dirty()

    async def stop(self) -> None:
        """Stop the periodic jobs and tree builds and end every change feed."""
        if self._state == "stopped":
            return
        self._state = "stopped"
        await self._downloads.stop()
        self._trees.close()
        self._changes.close()
        for timer in self._rechecks.values():
            timer.cancel()
        self._rechecks.clear()
        if self._rows_timer is not None:
            self._rows_timer.cancel()
            self._rows_timer = None
        tasks = [t for t in [*self._jobs, self._snapshot_job] if t is not None and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=5.0)
        self._jobs = []

    async def _refresh_trees(self) -> None:
        self._trees.rebuild_all()

    def _data_dir(self) -> Path:
        return Path(self._config.server.data_dir)

    async def _check_test_tracks(self) -> None:
        """Reshape the tree when hub test files appear, change or go."""
        found = await asyncio.to_thread(testtracks.fingerprint, self._data_dir())
        if found != self._test_files:
            self._test_files = found
            self._mark_tree_dirty()

    async def _refresh_health(self) -> None:
        await self._registry.refresh_health()

    async def _requeue(self) -> None:
        requeue = getattr(self._resolvers, "requeue_due", None)
        if callable(requeue):
            await requeue()

    async def _maintenance(self) -> None:
        for name, job in (
            ("cache gc", self._cache.gc),
            ("artwork gc", self._artwork.gc),
            ("engine event pruning", self._prune_engine_events),
            ("history retention", self._prune_plays),
        ):
            try:
                await job()
            except Exception:
                self._log.exception("%s failed", name)

    async def _prune_engine_events(self) -> None:
        await self._db.execute(
            "DELETE FROM engine_events WHERE id <="
            " (SELECT id FROM engine_events ORDER BY id DESC LIMIT 1 OFFSET ?)",
            (self.keep_engine_events,),
        )

    async def _prune_plays(self) -> None:
        if await self._plays.prune():
            self._mark_tree_dirty()  # days left the History folder

    # -- change notifications ------------------------------------------------------------

    def subscribe_changes(self) -> ChangeSubscription:
        return self._changes.subscribe()

    def _collection_ref(self) -> str | None:
        ref = self._config.browse.collection.strip()
        return ref or None

    def _publish_content(self, refs: Iterable[str], *, collection: bool = False) -> None:
        """A content change for these node refs. Engine only needs to hear about playlists
        it has been shown (they have wire ids), plus ``"0"`` when the list behind its
        collection view changed (or ``collection`` says so)."""
        collection_ref = self._collection_ref()
        ids: list[str] = []
        for ref in dict.fromkeys(refs):
            wire_id = self._ids.peek("node", ref)
            if wire_id is not None:
                ids.append(wire_id)
            if ref == collection_ref:
                ids.append(COLLECTION_ID)
        if collection:
            ids.append(COLLECTION_ID)
        if ids:
            self._changes.publish(ChangeBatch(playlist_ids=tuple(dict.fromkeys(ids))))

    def _rows_changed(self, ref: str) -> None:
        """``ref``'s row changed (its audio source): announce the lists showing it once
        the changes of the next ``rows_debounce_s`` are in. Rows are only re-read through a
        content change of the list on screen (a tracks change does not refresh them)."""
        if self._state != "running":
            return
        self._changed_rows.add(ref)
        if self._rows_timer is None:
            loop = asyncio.get_running_loop()
            self._rows_timer = loop.call_later(self.rows_debounce_s, self._flush_rows)

    def _lists_changed(self, list_ref: str) -> None:
        """The rows of the list ``list_ref`` changed (thumbnails it was served without
        landed): announced with the row changes of the next ``rows_debounce_s``."""
        if self._state != "running":
            return
        self._changed_lists.add(list_ref)
        if self._rows_timer is None:
            loop = asyncio.get_running_loop()
            self._rows_timer = loop.call_later(self.rows_debounce_s, self._flush_rows)

    def _flush_rows(self) -> None:
        self._rows_timer = None
        refs, self._changed_rows = sorted(self._changed_rows), set()
        lists, self._changed_lists = sorted(self._changed_lists), set()
        if (refs or lists) and self._state == "running":
            self._background.spawn(self._announce_rows(refs, lists), name="row changes")

    async def _announce_rows(self, refs: Sequence[str], known: Sequence[str] = ()) -> None:
        """One content change for the lists the tracks were listed in, as far as that is
        cheaply known (the catalog's last context, Wanted); the collection for a track no
        list is known for; and the ``known`` lists. Never a hierarchy change."""
        lists: list[str] = list(known)
        unplaced = False
        for ref in refs:
            found: list[str] = []
            try:
                context = await self._catalog.context_of(ref)
                if context and context.startswith(SEARCH_CONTEXT_PREFIX):
                    found.append(history_ref(context.removeprefix(SEARCH_CONTEXT_PREFIX)))
                elif context:
                    found.append(context)
                if await self._wanted.get(ref) is not None:
                    found.append(WANTED_REF)
            except Exception:
                self._log.exception("could not find the lists showing %s", ref)
            lists.extend(found)
            unplaced = unplaced or not found
        self._publish_content(lists, collection=unplaced)

    def _on_provider_changed(self, provider_id: str) -> None:
        """Registry listener: a provider's browse data changed (a rescan, a re-import)."""
        if self._state != "running":
            return
        self._trees.request_rebuild(provider_id, self._trees.change_debounce_s)
        refs = self._trees.node_refs(provider_id)
        collection = self._collection_ref()
        if collection is not None and collection.partition("/")[0] == provider_id:
            refs.append(collection)  # even before its node made it into the tree
        self._publish_content(refs)

    def _on_search_changed(self, query_norm: str) -> None:
        """Search listener: late results changed a query's merged list. Its thumbnails are
        fetched at once, before the player asks for the list again."""
        if self._state != "running":
            return
        self._publish_content([history_ref(query_norm)])
        self._mark_tree_dirty()
        self._background.spawn(
            self._prefetch_search_artwork(query_norm), name=f"search {query_norm!r}: artwork"
        )

    # -- thumbnails that land after their list was served ---------------------------------

    async def _prefetch_search_artwork(self, query_norm: str) -> None:
        try:
            result = await self._search.cached(query_norm)
        except Exception:
            self._log.exception("could not read the merged result of %r", query_norm)
            return
        if result is not None:
            await self._prefetch_artwork(result.tracks, history_ref(query_norm))

    async def _prefetch_artwork(self, tracks: Sequence[Track], list_ref: str) -> None:
        """Start the thumbnail fetches of the first ``artwork_rows`` rows of a list (at
        most ``ArtworkService.max_concurrent_fetches`` at a time, each provider's host rate
        limits applying) without waiting for them; the list is refreshed when they land."""
        head = [t for t in tracks[: max(0, self._config.browse.artwork_rows)] if t.artwork]
        if not head:
            return
        try:
            art = await self._artwork.get_many([t.artwork for t in head], budget_s=0.0)
        except Exception:
            self._log.exception("prefetching the artwork of %s failed", list_ref)
            return
        self._await_thumbnails(head, art, list_ref=list_ref)

    def _await_thumbnails(
        self,
        tracks: Iterable[Track],
        art: Mapping[str, bytes],
        *,
        list_ref: str | None = None,
        row: str | None = None,
    ) -> None:
        """Remember the list (or the track) that went without the thumbnails of
        ``tracks`` still being made, to refresh it when they land (``_on_thumbnail``)."""
        for track in tracks:
            ref = track.artwork
            if ref is None or artwork_key(ref) in art or not self._artwork.fetching(ref):
                continue
            key = artwork_key(ref)
            waiting = self._art_lists if list_ref is not None else self._art_rows
            if key not in waiting and len(waiting) >= _MAX_AWAITED_THUMBNAILS:
                continue
            waiting.setdefault(key, set()).add(list_ref if list_ref is not None else row or "")

    def _on_thumbnail(self, key: str, made: bool) -> None:
        """Artwork listener: a thumbnail fetch ended. A new thumbnail refreshes the lists
        served without it; a miss changes no row worth a refresh."""
        lists = self._art_lists.pop(key, set())
        rows = self._art_rows.pop(key, set())
        if not made:
            return
        for list_ref in lists:
            self._lists_changed(list_ref)
        for ref in rows:
            if ref:
                self._rows_changed(ref)

    def _on_tree_changed(self, _provider_id: str) -> None:
        self._mark_tree_dirty()

    def _wanted_changed(self) -> None:
        self._publish_content([WANTED_REF])
        self._mark_tree_dirty()

    def _history_changed(self) -> None:
        """A search ran: Search History changed now, or will once the search engine's own
        writes (which may finish in the background, unannounced) land. Re-check shortly
        after too; an unchanged tree announces nothing."""
        self._mark_tree_dirty()
        if self._state != "running":
            return
        loop = asyncio.get_running_loop()
        for delay in self.history_recheck_s:
            timer = self._rechecks.pop(delay, None)
            if timer is not None:
                timer.cancel()  # trailing: a burst of searches re-checks once
            self._rechecks[delay] = loop.call_later(delay, self._mark_tree_dirty)

    # -- GetLibraries / GetLibrary -------------------------------------------------------

    async def libraries(self) -> list[LibraryInfo]:
        server = self._config.server
        return [LibraryInfo(id=server.library_id, title=sanitize(server.display_name) or "Hub")]

    async def library_tree(self, library_id: str | None) -> list[TreeNode]:
        if library_id and library_id != self._config.server.library_id:
            raise UnknownId(library_id)
        self._trees.check_stale()
        snapshot = self._snapshot
        if snapshot is not None and self._snapshot_gen == self._tree_gen:
            return list(snapshot)
        task = self._snapshot_flight.task("snapshot", self._refresh_snapshot)
        if snapshot is None:
            try:
                return list(await asyncio.shield(task))
            except Exception:
                self._log.exception("could not assemble the library tree")
                return []
        done, _ = await asyncio.wait({task}, timeout=self.tree_wait_s)
        if done and not task.cancelled() and task.exception() is None:
            return list(task.result())
        return list(snapshot)  # stale beats late

    def _mark_tree_dirty(self) -> None:
        self._tree_gen += 1
        if self._state != "running":
            return
        job = self._snapshot_job
        if job is None or job.done():
            self._snapshot_job = self._background.spawn(
                self._snapshot_loop(), name="library tree snapshot"
            )

    async def _snapshot_loop(self) -> None:
        await asyncio.sleep(self.snapshot_debounce_s)
        while self._state == "running" and self._snapshot_gen != self._tree_gen:
            task = self._snapshot_flight.task("snapshot", self._refresh_snapshot)
            await asyncio.wait({task})
            if task.cancelled() or task.exception() is not None:
                self._log.warning("library tree refresh failed: %r", task.exception())
                return

    async def _refresh_snapshot(self) -> list[TreeNode]:
        """Assemble the tree; announce a hierarchy change when it differs."""
        generation = self._tree_gen
        providers = [
            (pid, self._trees.title(pid), self._trees.subtree(pid))
            for pid in self._trees.folder_providers()
        ]
        requests = await self._requests_entry()
        history = await self._history.list()
        wanted_count = await self._wanted.count()
        played = await self._plays.days()
        downloads = await self._downloads.entries()
        tests = await asyncio.to_thread(testtracks.present, self._data_dir())
        self._test_files = await asyncio.to_thread(testtracks.fingerprint, self._data_dir())
        nodes = await assemble_tree(
            ids=self._ids,
            providers=providers,
            history=history,
            wanted_count=wanted_count,
            max_tracks_per_list=self._config.browse.max_tracks_per_list,
            played=played,
            tests=len(tests) if tests or self._config.debug.test_tracks else None,
            downloads=downloads,
            requests=requests,
        )
        previous = self._snapshot
        self._snapshot = nodes
        self._snapshot_gen = generation
        # Only what players see: track_count never crosses the bridge, so a count that
        # moved (late results, a new Wanted entry) is no hierarchy change.
        if previous is not None and _shape(nodes) != _shape(previous):
            self._changes.publish(ChangeBatch(hierarchy_changed=True))
        return nodes

    # -- GetTracks -----------------------------------------------------------------------

    def _per_list(self) -> int:
        return max(1, self._config.browse.max_tracks_per_list)

    def _list_limit(self, page_size: int | None) -> int:
        limit = self._per_list()
        if self._config.browse.honor_page_size and page_size is not None and page_size > 0:
            limit = min(limit, page_size)
        return limit

    async def list_tracks(
        self,
        playlist_id: str | None,
        *,
        page_size: int | None = None,
        filters: Sequence[TrackFilter] = (),
        sort: Sequence[SortSpec] = (),
        budget_s: float | None = None,
    ) -> list[TrackView]:
        loop = asyncio.get_running_loop()
        budget = _budget(self._config.browse.deadline_ms, budget_s)
        deadline = loop.time() + budget
        wanted_filters = engine_filters(filters)
        if unsatisfiable(wanted_filters):
            return []  # e.g. a key index that does not exist: Engine DJ lists nothing
        # The party's text per row of the Requests list (filled by _node_tracks).
        comments: dict[str, str] = {}
        if playlist_id is None or playlist_id in COLLECTION_IDS:
            tracks, context, record = await self._collection_tracks(deadline, comments=comments)
        else:
            resolved = await self._ids.resolve(playlist_id)
            if resolved is None or resolved[0] != "node":
                return []
            tracks, context, record = await self._node_tracks(
                resolved[1], deadline, comments=comments
            )
        if wanted_filters:
            # On the values the rows show (a player's analysis, a match): Match works for
            # tracks the provider had no BPM or key for.
            shown = {t.ref for t in self._filter(await self._shown(tracks), wanted_filters)}
            tracks = [t for t in tracks if t.ref in shown]
        tracks = _dedupe(tracks)
        if sort:
            tracks = sort_tracks(
                tracks, sort, comment=await self._comment_sort(tracks, sort, comments)
            )
        tracks = tracks[: self._list_limit(page_size)]
        return await self._views(
            tracks, deadline=deadline, record=record, context=context, comments=comments
        )

    async def _collection_tracks(
        self, deadline: float, *, comments: dict[str, str] | None = None
    ) -> tuple[list[Track], str | None, bool]:
        """Engine's collection: the list of ``browse.collection`` (normally the Local
        provider's "All tracks", the playable library)."""
        ref = self._collection_ref()
        if ref is None:
            return [], None, False
        return await self._node_tracks(ref, deadline, comments=comments)

    async def _node_tracks(
        self, ref: str, deadline: float, *, comments: dict[str, str] | None = None
    ) -> tuple[list[Track], str | None, bool]:
        """``(tracks, catalog context, record)`` for a node ref. ``record`` is False for
        lists read from the catalog itself (history entries, Wanted, History days, the
        party's Requests). For Requests, ``comments`` receives the party's text per ref,
        which goes before each row's own comment."""
        per_list = self._per_list()
        hub = parse_hub_ref(ref)
        if hub is not None:
            if hub.kind == "requests":
                rows = (await self._requests_rows())[:per_list]
                if comments is not None:
                    comments.update(_party_comments(rows))
                # The context names the list, so thumbnails that land late refresh it.
                return await self._from_catalog([r.ref for r in rows]), REQUESTS_REF, False
            if hub.kind == "history_entry" and hub.query_norm is not None:
                entry = await self._history.get(hub.query_norm)
                refs = entry.track_refs if entry is not None else []
                return await self._from_catalog(refs[:per_list]), None, False
            if hub.kind == "wanted":
                entries = await self._wanted.list(limit=per_list)
                return await self._from_catalog([e.ref for e in entries]), None, False
            if hub.kind == "played_day" and hub.day is not None:
                refs = await self._plays.tracks(hub.day)
                return await self._from_catalog(refs[:per_list]), None, False
            if hub.kind == "download_list" and hub.list_id is not None:
                refs = await self._downloads.track_refs(hub.list_id)
                return await self._from_catalog(refs[:per_list]), None, False
            if hub.kind == "tests":
                found = await asyncio.to_thread(testtracks.tracks, self._data_dir())
                return found, None, True  # recorded: GetTrack answers from the catalog
            if hub.kind == "part" and hub.provider and hub.key is not None and hub.part:
                page = PageRequest(offset=(hub.part - 1) * per_list, limit=per_list)
                tracks = await self._browse(hub.provider, hub.key, page, deadline, ref)
                return tracks, node_ref(hub.provider, hub.key), True
            return [], None, False  # the hub's own folders hold no tracks
        if ref.startswith(HUB_PROVIDER + "/"):
            return [], None, False  # a hub ref this version does not know
        try:
            pid, key = split_node_ref(ref)
        except ValueError:
            return [], None, False
        tracks = await self._browse(pid, key, PageRequest(offset=0, limit=per_list), deadline, ref)
        return tracks, ref, True

    async def _browse(
        self, provider_id: str, key: str, page: PageRequest, deadline: float, ref: str
    ) -> list[Track]:
        remaining = deadline - asyncio.get_running_loop().time() - self.browse_reserve_s
        try:
            result = await self._registry.browse(
                provider_id, key, page, budget_s=max(0.0, remaining)
            )
        except Exception:
            self._log.exception("browse of %s/%s failed", provider_id, key)
            return []
        if not result.has_value or result.value is None:
            # Engine never waits: a pending call lands in the cache, and the list on screen
            # is announced when it does, so the player fetches it again.
            self._log.debug(
                "browse %s/%s: no tracks yet (%s)", provider_id, key, result.error or result.state
            )
            if result.state == "pending":
                self._announce_when_listed(provider_id, key, page, ref)
            return []
        return list(result.value.tracks)

    def _announce_when_listed(
        self, provider_id: str, key: str, page: PageRequest, ref: str
    ) -> None:
        """Wait in the background for a browse call still in flight (the same call joins
        its single flight) and publish a content change for ``ref`` once it lands with
        tracks."""
        if self._state != "running":
            return
        waiter = (provider_id, key, page.offset, page.limit)
        if waiter in self._list_waiters:
            return
        self._list_waiters.add(waiter)

        async def wait() -> None:
            try:
                result = await self._registry.browse(provider_id, key, page, budget_s=None)
            except Exception:
                self._log.debug("browse %s/%s failed in the background", provider_id, key)
                return
            finally:
                self._list_waiters.discard(waiter)
            if result.has_value and result.value is not None and result.value.tracks:
                self._log.info(
                    "browse %s/%s landed late (%d tracks); announcing it",
                    provider_id,
                    key,
                    len(result.value.tracks),
                )
                self._publish_content([ref])
                await self._prefetch_artwork(result.value.tracks, ref)

        task = self._background.spawn(wait(), name=f"browse {provider_id}/{key}: late")
        if task.done():  # background work is shut down: the coroutine never ran
            self._list_waiters.discard(waiter)

    async def _from_catalog(self, refs: Sequence[str]) -> list[Track]:
        found = await self._catalog.get_many(refs)
        return [found[ref] for ref in refs if ref in found]

    def _filter(self, tracks: list[Track], filters: Sequence[TrackFilter]) -> list[Track]:
        try:
            return list(apply_filters(tracks, filters))
        except Exception:
            if "apply_filters" not in self._warned:
                self._warned.add("apply_filters")
                self._log.warning(
                    "search.apply_filters failed; using the core's own rules", exc_info=True
                )
            return [t for t in tracks if matches_filters(t, filters)]

    async def _views(
        self,
        tracks: list[Track],
        *,
        deadline: float,
        record: bool,
        context: str | None,
        comments: Mapping[str, str] | None = None,
    ) -> list[TrackView]:
        """Wire ids, the catalog (before returning: GetTrack answers from it), artwork for
        the first rows within the remaining budget, every row's artwork id (from the
        thumbnail cache, after those fetches), then the display rules. ``comments``
        (ref -> text) goes before a row's own comment (the party's Requests)."""
        storable = [t for t in tracks if _is_utf8(t.ref)]
        if len(storable) != len(tracks):
            self._log.warning(
                "dropped %d track(s) whose key is not valid text", len(tracks) - len(storable)
            )
        if not storable:
            return []
        wire_ids = await self._ids.wire_ids("track", [t.ref for t in storable])
        if record:
            try:
                await self._catalog.put_many(storable, context=context)
            except Exception:
                self._log.exception("could not record %d listed tracks", len(storable))
        rows = max(0, self._config.browse.artwork_rows)
        art = await self._artwork_for(storable[:rows], deadline)
        list_ref = _list_of(context)
        if list_ref is not None:
            self._await_thumbnails(storable[:rows], art, list_ref=list_ref)
        versions = await self._artwork_versions(storable)
        sources = await self._sources_of(storable)
        matched = await self._metadata_of(storable)
        analysed = await self._analysis_of(storable)
        tags: dict[str, str | None] = {}
        views: list[TrackView] = []
        for position, (track, wire_id) in enumerate(zip(storable, wire_ids, strict=True)):
            if track.provider not in tags:
                tags[track.provider] = self._trees.tag(track.provider)
            image = None
            if position < rows and track.artwork is not None:
                image = art.get(artwork_key(track.artwork))
            view = self._row(
                apply_metadata(track, matched.get(track.ref)),
                wire_id,
                tags[track.provider],
                image,
                versions,
                source=sources.get(track.ref),
                analysis=analysed.get(track.ref),
            )
            note = comments.get(track.ref) if comments else None
            if note:
                view = view.model_copy(update={"comment": _with_party_comment(note, view.comment)})
            views.append(view)
        return views

    def _row(
        self,
        track: Track,
        wire_id: str,
        tag: str | None,
        image: bytes | None,
        versions: dict[str, str | None],
        *,
        source: str | None = None,
        analysis: PlayerAnalysis | None = None,
    ) -> TrackView:
        # A player's analysis wins over every other BPM/key (core/performance.py).
        track = apply_analysis(track, analysis)
        key = artwork_key(track.artwork) if track.artwork is not None else None
        return track_view(
            track,
            wire_id,
            config=self._config.display,
            tag=tag,
            artwork=image,
            artwork_version=versions.get(key) if key is not None else None,
            # A cached miss: no usable image (until the miss expires and it is tried again).
            artwork_missing=key is not None and key in versions and versions[key] is None,
            source=source,
        )

    # -- audio sources (the comment column) ----------------------------------------------

    async def _sources_of(self, tracks: Sequence[Track]) -> dict[str, str]:
        """The resolvers the tracks' audio came from, where known. An owned library file
        is named by its provider's tag ("EN"), like the provider's own rows."""
        refs = [t.ref for t in tracks if t.provider != _LOCAL_PROVIDER]
        if not refs:
            return {}
        try:
            found = await self._sources.get_many(refs)
        except Exception:
            self._log.exception("looking up the audio sources of %d tracks failed", len(refs))
            return {}
        return {ref: self._trees.tag(source) or source for ref, source in found.items()}

    async def _metadata_of(self, tracks: Sequence[Track]) -> dict[str, MatchedMetadata]:
        """The BPM and key matches found for the tracks (``trackmeta``), where known."""
        refs = [t.ref for t in tracks if t.provider != _LOCAL_PROVIDER]
        if not refs:
            return {}
        try:
            return await self._metadata.get_many(refs)
        except Exception:
            self._log.exception("looking up the matched metadata of %d tracks failed", len(refs))
            return {}

    async def on_match_metadata(self, track_ref: str, match: Track) -> None:
        """``ResolverChain(on_metadata=...)``: a resolver matched ``track_ref`` to ``match``
        (Beatport, by ISRC); its BPM and key go on the track's rows, which are refreshed
        like those of a new audio source when that is news."""
        meta = MatchedMetadata.of(match)
        if meta is None or track_ref.startswith(f"{_LOCAL_PROVIDER}:"):
            return
        try:
            changed = await self._metadata.record(track_ref, meta)
        except Exception:
            self._log.exception("could not record the matched metadata of %s", track_ref)
            return
        if changed:
            self._log.debug(
                "%s: BPM %s, key %s from %s", track_ref, meta.bpm, meta.key_camelot, match.ref
            )
            self._rows_changed(track_ref)

    async def _comment_sort(
        self,
        tracks: Sequence[Track],
        sort: Sequence[SortSpec],
        comments: Mapping[str, str] | None = None,
    ) -> Callable[[Track], str | None] | None:
        """The comment column of each track, for a sort by comment; None without one.
        ``comments``: the party's text that goes before it (Requests rows)."""
        if not any(spec.field == "comment" for spec in sort):
            return None
        sources = await self._sources_of(tracks)
        display = self._config.display
        trees = self._trees
        party = comments or {}

        def comment(track: Track) -> str | None:
            own = display_comment(trees.tag(track.provider), sources.get(track.ref), display)
            note = party.get(track.ref)
            return _with_party_comment(note, own) if note else own

        return comment

    async def _note_source(self, track: Track, resolver_id: str | None) -> None:
        """Remember that ``track``'s audio came from ``resolver_id`` and refresh its rows
        when that is news. ``cache`` stands for the resolver its audio link names; a
        stream-on-load WAV keeps the source its audio was decoded from."""
        if track.provider == _LOCAL_PROVIDER or not isinstance(resolver_id, str):
            return
        if resolver_id == track.provider:
            return  # an owned library's own track, served from its own file
        rid: str | None = resolver_id
        try:
            if rid == _CACHE_RESOLVER:
                rid = await self._sources.linked_via(track.ref)
            if not rid or rid in (_CACHE_RESOLVER, STREAM_RESOLVER_ID):
                return
            if await self._sources.get(track.ref) == rid:
                return
            changed = await self._sources.record(track.ref, rid)
        except Exception:
            self._log.exception("could not record the audio source of %s", track.ref)
            return
        if changed:
            self._log.debug("%s: audio from %s", track.ref, rid)
            self._rows_changed(track.ref)

    async def _artwork_versions(self, tracks: Sequence[Track]) -> dict[str, str | None]:
        refs = [t.artwork for t in tracks if t.artwork is not None]
        if not refs:
            return {}
        try:
            return await self._artwork.versions(refs)
        except Exception:
            self._log.exception("artwork versions failed")
            return {}

    async def _artwork_for(self, tracks: Sequence[Track], deadline: float) -> dict[str, bytes]:
        refs = [t.artwork for t in tracks if t.artwork is not None]
        if not refs:
            return {}
        remaining = deadline - asyncio.get_running_loop().time() - self.artwork_reserve_s
        budget = min(self._config.browse.artwork_budget_ms / 1000, remaining)
        try:
            return await self._artwork.get_many(refs, budget_s=max(0.0, budget))
        except Exception:
            self._log.exception("artwork lookup failed")
            return {}

    # -- SearchTracks / GetSearchFilters -------------------------------------------------

    def _search_limit(self, page_size: int | None) -> int:
        cfg = self._config.search
        limit = max(1, cfg.max_results)
        if cfg.honor_page_size and page_size is not None and page_size > 0:
            limit = min(limit, page_size)
        return limit

    def _searchable(self, text: str) -> str | None:
        norm = normalize_query(text)
        if not norm or len(norm) < self._config.search.min_query_chars:
            return None
        return norm

    async def search(
        self,
        query: str,
        *,
        page_size: int | None = None,
        filters: Sequence[TrackFilter] = (),
        sort: Sequence[SortSpec] = (),
        budget_s: float | None = None,
    ) -> list[TrackView]:
        loop = asyncio.get_running_loop()
        budget = _budget(self._config.search.deadline_ms, budget_s)
        deadline = loop.time() + budget
        text = sanitize(query)
        if self._searchable(text) is None:
            return []
        wanted_filters = engine_filters(filters)
        if unsatisfiable(wanted_filters):
            return []
        limit = self._search_limit(page_size)
        try:
            result = await self._search.search(
                text,
                limit=limit,
                filters=wanted_filters,
                budget_s=max(0.0, deadline - loop.time() - self.browse_reserve_s),
            )
        except Exception:
            self._log.exception("search for %r failed", text)
            return []
        finally:
            if not self._history_events:
                self._history_changed()
        tracks = _dedupe(result.tracks)[:limit]
        if sort:
            # Explicit column sorts reorder the ranking; DATE_ADDED (what the SC LIVE 4
            # always sends) keeps it, see display.sort_tracks.
            tracks = sort_tracks(tracks, sort, comment=await self._comment_sort(tracks, sort))
        # The search engine records results in the catalog itself; recording them again
        # (unchanged rows are not rewritten) keeps GetTrack working whatever its timing.
        return await self._views(
            tracks,
            deadline=deadline,
            record=True,
            context=SEARCH_CONTEXT_PREFIX + result.query_norm,
        )

    async def search_filters(
        self, query: str | None, *, budget_s: float | None = None
    ) -> SearchFilterOptions:
        try:
            return await self._search_filters(query, budget_s=budget_s)
        except Exception:
            # Never an error: the player would show the whole search as one.
            self._log.exception("browse columns for %r failed", query)
            return SearchFilterOptions()

    async def _search_filters(
        self, query: str | None, *, budget_s: float | None
    ) -> SearchFilterOptions:
        loop = asyncio.get_running_loop()
        budget = _budget(self._config.browse.deadline_ms, budget_s)
        deadline = loop.time() + budget
        text = sanitize(query) if query else ""
        norm = self._searchable(text) if text else None
        if norm is not None:
            try:
                result = await self._search.cached(norm)
            except Exception:
                self._log.exception("cached search lookup failed")
                result = None
            if result is not None:
                return self._facets_from_tracks(await self._shown(result.tracks))
            return await self._facets_from_index(text)
        # No search (or one too short to run): the collection's columns, as Engine DJ
        # answers an empty query with the whole collection's.
        try:
            tracks, _context, _record = await self._collection_tracks(deadline)
        except Exception:
            self._log.exception("listing the collection for its browse columns failed")
            tracks = []
        return self._facets_from_tracks(await self._shown(tracks))

    def _format_keys(self, keys: Iterable[MusicalKey]) -> list[str]:
        """Engine's decimal key indexes, in Camelot order (1A, 1B, 2A, ... 12B)."""
        ordered = sorted(set(keys), key=_camelot_order)
        return [str(key_index(key)) for key in ordered][:_FACET_LIMIT]

    def _facets_from_tracks(self, tracks: Sequence[Track]) -> SearchFilterOptions:
        bpms = {b for b in (round_bpm(t.bpm) for t in tracks) if b is not None}
        keys = [k for k in (parsed_key(t) for t in tracks) if k is not None]
        return SearchFilterOptions(
            genres=_text_values(t.genre for t in tracks),
            artists=_text_values(a for t in tracks for a in t.artists),
            albums=_text_values(t.album for t in tracks),
            bpms=[str(b) for b in sorted(bpms)][:_FACET_LIMIT],
            keys=self._format_keys(keys),
        )

    async def _facets_from_index(self, text: str | None) -> SearchFilterOptions:
        async def distinct(field: FilterField) -> list[str]:
            try:
                return await self._index.distinct_values(
                    None, field, text=text or None, limit=_FACET_LIMIT
                )
            except Exception:
                self._log.exception("browse column %s failed", field)
                return []

        genres, artists, albums, bpms, keys = await asyncio.gather(
            *(distinct(field) for field in _FACET_FIELDS)
        )
        parsed = [k for k in map(parse_key, keys) if k is not None]
        return SearchFilterOptions(
            genres=genres, artists=artists, albums=albums, bpms=bpms, keys=self._format_keys(parsed)
        )

    # -- GetTrack ------------------------------------------------------------------------

    async def get_track(self, track_id: str, *, budget_s: float | None = None) -> TrackBlobInfo:
        detail = await self.track_detail(track_id, resolve=True, budget_s=budget_s)
        media = detail.media
        if media is None:
            raise TrackUnavailable(detail.track.ref)
        return TrackBlobInfo(
            url=self._blob_url(media.token, media.ext), file_size=media.size, track=detail.track
        )

    async def track_detail(
        self, track_id: str, *, resolve: bool, budget_s: float | None = None
    ) -> TrackDetail:
        loop = asyncio.get_running_loop()
        budget = (
            self._config.eaas.gettrack_budget_ms / 1000 if budget_s is None else max(0.0, budget_s)
        )
        deadline = loop.time() + budget
        track = await self._known_track(track_id)
        versions = await self._artwork_versions([track])
        sources = await self._sources_of([track])
        shown = apply_metadata(track, (await self._metadata_of([track])).get(track.ref))
        view = self._row(
            shown,
            track_id,
            self._trees.tag(track.provider),
            None,
            versions,
            source=sources.get(track.ref),
            analysis=(await self._analysis_of([track])).get(track.ref),
        )
        if not resolve:
            return TrackDetail(track=view)
        await self._settle_history()  # a result was opened: its search has settled
        if track.provider == testtracks.TEST_PROVIDER:
            test = await asyncio.to_thread(testtracks.source_for, self._data_dir(), track.key)
            if test is None:
                return TrackDetail(track=view)  # unregistered since it was listed
            token = await self._blob_token(track.ref, testtracks.RESOLVER_ID, test)
            return TrackDetail(
                track=view, media=MediaInfo(token=token, ext=test.ext, size=test.size)
            )
        hit = await self._streamed(track)
        if hit is None:
            hit = await self._resolve(track, deadline)
        if hit is None:
            hit = await self._stream_on_load(track)
            if hit is not None:
                await self._wanted_miss(track, prepare=False)
                resolver_id, source = hit
                token = await self._blob_token(track.ref, resolver_id, source)
                media = MediaInfo(token=token, ext=source.ext, size=source.size)
                return TrackDetail(track=view, media=media)
        if hit is None:
            await self._wanted_miss(track)
            return TrackDetail(track=view)
        resolver_id, source = hit
        token = await self._blob_token(track.ref, resolver_id, source)
        await self._mark_resolved(track.ref)
        if self._state == "running":  # off the GetTrack path
            self._background.spawn(
                self._note_source(track, served_by(resolver_id, source)),
                name=f"audio source of {track.ref}",
            )
        media = MediaInfo(token=token, ext=source.ext, size=source.size)
        return TrackDetail(track=view, media=media)

    async def _known_track(self, track_id: str) -> Track:
        """The catalog's track behind a track wire id; ``UnknownId`` otherwise."""
        resolved = await self._ids.resolve(track_id)
        if resolved is None or resolved[0] != "track":
            raise UnknownId(track_id)
        track = await self._catalog.get(resolved[1])
        if track is None:
            raise UnknownId(track_id)
        return track

    async def artwork_by_id(
        self, artwork_id: str, *, budget_s: float | None = None
    ) -> bytes | None:
        parsed = parse_artwork_id(artwork_id)
        if parsed is None:
            raise UnknownId(artwork_id)
        track_id, digest, version = parsed
        track = await self._known_track(track_id)
        ref = track.artwork
        if ref is None or artwork_digest(ref) != digest:
            return None  # the track's cover changed: this id names an image it no longer has
        key = artwork_key(ref)
        if version is not None:
            # One id, one image: a remade thumbnail has another version, hence another id.
            current = (await self._artwork_versions([track])).get(key)
            if current != version:
                return None
        budget = (
            self._config.browse.artwork_budget_ms / 1000 if budget_s is None else max(0.0, budget_s)
        )
        try:
            found = await self._artwork.get_many([ref], budget_s=budget)
        except Exception:
            self._log.exception("artwork of %s failed", track.ref)
            return None
        data = found.get(key)
        if data is None and self._artwork.fetching(ref):
            # Not yet: the edge must not remember it as missing. The lists showing the
            # track are refreshed once it lands, with an id that names the new thumbnail.
            self._await_thumbnails([track], found, row=track.ref)
            raise ArtworkNotReady(artwork_id)
        return data

    async def _settle_history(self) -> None:
        flush = getattr(self._search, "flush_history", None)
        if not callable(flush):
            return
        try:
            await flush()
        except Exception:
            self._log.exception("could not record the last search in Search History")

    async def track_loading(self, track_id: str, *, peer: str | None) -> None:
        await self._settle_history()  # a result was loaded: its search has settled
        ref = (await self._known_track(track_id)).ref
        self._log.info("a player (%s) loaded %s onto a deck", sanitize(peer) or "?", ref)
        await self.record_engine_event(
            peer=peer,
            method="TrackLoading",
            payload=b"",
            decoded={"track_id": track_id, "ref": ref},
        )
        await self._record_play(ref, peer)
        await self._party_loaded(ref, peer)

    async def _record_play(self, ref: str, peer: str | None) -> None:
        """Add the load to today's History playlist and refresh it (debounced, like row
        changes). Only the first load of a day reshapes the tree: a new day playlist, maybe
        a new month folder, announced as one hierarchy change by the snapshot."""
        try:
            load = await self._plays.record(ref, peer=peer)
        except Exception:
            self._log.exception("could not record the load of %s in History", ref)
            return
        if load is None:
            return  # a reload on the same player: listed already
        day_ref = played_day_ref(load.day)
        if load.new_day:
            # Its wire id now, so the content change below names it whatever the
            # snapshot's timing.
            await self._ids.node_id(day_ref)
            self._mark_tree_dirty()
        self._lists_changed(day_ref)

    async def library_uuid(self) -> str:
        """``server.library_id`` when it is a UUID; else one generated once and kept in
        the database (``kv`` core/library_uuid)."""
        if self._library_uuid is not None:
            return self._library_uuid
        async with self._uuid_lock:
            if self._library_uuid is None:
                configured = _as_uuid(self._config.server.library_id)
                stored = await self._db.kv_get(_KV_NAMESPACE, "library_uuid")
                if configured is not None:
                    self._library_uuid = configured
                elif isinstance(stored, str) and _as_uuid(stored) is not None:
                    self._library_uuid = _as_uuid(stored)
                else:
                    value = str(uuid.uuid4())
                    await self._db.kv_set(_KV_NAMESPACE, "library_uuid", value)
                    self._library_uuid = value
            assert self._library_uuid is not None
            return self._library_uuid

    def _max_size(self) -> int:
        return min(self._config.eaas.max_file_size, UINT32_MAX)

    def _usable(self, hit: Any, track: Track) -> Hit | None:
        if hit is None:
            return None
        try:
            resolver_id, source = hit
            size, ext = source.size, source.ext
        except Exception:
            self._log.warning("resolver chain returned garbage for %s", track.ref)
            return None
        if not isinstance(size, int) or isinstance(size, bool) or not 0 < size <= self._max_size():
            self._log.warning(
                "resolver %r: %s has size %r, outside 1..%d; treated as a miss",
                resolver_id,
                track.ref,
                size,
                self._max_size(),
            )
            return None
        if ext not in AUDIO_EXTENSIONS or not isinstance(resolver_id, str):
            self._log.warning("resolver %r: %s has extension %r", resolver_id, track.ref, ext)
            return None
        return resolver_id, source

    async def _resolve(self, track: Track, deadline: float) -> Hit | None:
        loop = asyncio.get_running_loop()
        budget = max(0.0, min(self._config.eaas.resolve_budget_ms / 1000, deadline - loop.time()))
        try:
            hit = self._usable(
                await self._bounded(self._resolvers.resolve(track, budget_s=budget), budget),
                track,
            )
        except TimeoutError:
            self._log.warning("the resolver chain overran its %.2f s for %s", budget, track.ref)
            hit = None
        except Exception:
            self._log.exception("resolving %s failed", track.ref)
            hit = None
        if hit is not None:
            return hit
        eager = getattr(self._resolvers, "eager", None)
        remaining = deadline - loop.time() - self.eager_reserve_s
        if not callable(eager) or remaining <= 0:
            return None
        try:
            return self._usable(
                await self._bounded(eager(track, budget_s=remaining), remaining), track
            )
        except TimeoutError:
            self._log.warning("eager acquisition overran its %.2f s for %s", remaining, track.ref)
            return None
        except Exception:
            self._log.exception("eager acquisition of %s failed", track.ref)
            return None

    async def _bounded(self, call: Awaitable[T], budget_s: float) -> T:
        """Engine never waits: the chain keeps its own budgets, and this stops waiting for
        one that does not (``TimeoutError``)."""
        async with asyncio.timeout(budget_s + self.resolve_grace_s):
            return await call

    async def _streamed(self, track: Track) -> Hit | None:
        """Stream on load: the stream under way for ``track``."""
        if self._streamer is None:
            return None
        try:
            return self._usable(await self._streamer.existing(track), track)
        except Exception:
            self._log.exception("stream on load: looking up %s failed", track.ref)
            return None

    async def _stream_on_load(self, track: Track) -> Hit | None:
        if self._streamer is None:
            return None
        try:
            return self._usable(await self._streamer.start(track), track)
        except Exception:
            self._log.exception("stream on load: starting %s failed", track.ref)
            return None

    async def _on_stream_result(self, track: Track, note: str | None) -> None:
        """A stream on load is complete (``note`` None) or was given up. Either changes
        what the party shows for the track (its availability)."""
        try:
            await self._stream_result(track, note)
        finally:
            await self._party_ref_changed(track.ref)

    async def _stream_result(self, track: Track, note: str | None) -> None:
        if note is None:
            # Its source was recorded when its audio was acquired; the rows showing it
            # are refreshed now that it plays from the cache.
            self._rows_changed(track.ref)
            # What the player writes back for the stream belongs to the stored original.
            try:
                await self._performance.stream_completed(track.ref, STREAM_RESOLVER_ID)
            except Exception:
                self._log.exception("write-back: could not map %s's stream", track.ref)
            await self._mark_resolved(track.ref)
            return
        try:
            if await self._wanted.get(track.ref) is not None:
                await self._wanted.set_status(
                    track.ref, "failed", sanitize(note, max_len=_MAX_NOTE_CHARS) or None
                )
        except Exception:
            self._log.exception("could not update Wanted for %s", track.ref)
            return
        self._wanted_changed()

    async def _wanted_miss(self, track: Track, *, prepare: bool = True) -> None:
        ref = track.ref
        try:
            context = await self._catalog.context_of(ref)
            await self._wanted.add(ref, context=context)
        except Exception:
            self._log.exception("could not add %s to Wanted", ref)
        if prepare and self._config.resolve.prepare_on_wanted:
            try:
                self._resolvers.enqueue_prepare(track)
            except Exception:
                self._log.exception("could not queue %s for preparation", ref)
        self._wanted_changed()

    async def _mark_resolved(self, ref: str) -> None:
        try:
            entry = await self._wanted.get(ref)
            if entry is None or entry.status == "resolved":
                return
            await self._wanted.set_status(ref, "resolved")
        except Exception:
            self._log.exception("could not mark %s resolved in Wanted", ref)
            return
        self._wanted_changed()

    def _blob_url(self, token: str, ext: str) -> str:
        template = self._config.eaas.blob_url_template
        try:
            url = template.format(token=token, ext=ext)
        except (KeyError, IndexError, ValueError, AttributeError):
            url = ""
        if token not in url:
            if "blob_url_template" not in self._warned:
                self._warned.add("blob_url_template")
                self._log.warning("eaas.blob_url_template is unusable; using the default")
            url = DEFAULT_BLOB_URL_TEMPLATE.format(token=token, ext=ext)
        return url

    async def _blob_token(self, ref: str, resolver_id: str, source: AudioSource) -> str:
        """The token for this exact source, reused when the same track, resolver, locator,
        size and extension come back; else a new one stored in ``blobs``."""
        try:
            locator = source.locator
            locator_json: str | None = json.dumps(
                locator, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            if not isinstance(locator, dict):
                locator_json = None
        except Exception:
            locator_json = None
        size, ext = source.size, str(source.ext)
        # Without a storable locator the token only lives in memory (until a restart).
        identity = locator_json if locator_json is not None else f"memory:{id(source)}"
        key = (ref, resolver_id, identity, size, ext)
        async with self._blob_lock:
            token = self._blob_tokens.get(key)
            if token is None and locator_json is not None:
                token = await self._db.fetchval(
                    "SELECT token FROM blobs WHERE track_ref = ? AND resolver = ?"
                    " AND locator = ? AND size = ? AND ext = ? ORDER BY created_at LIMIT 1",
                    (ref, resolver_id, locator_json, size, ext),
                )
            if token is None:
                token = await self._new_token(ref, resolver_id, source, locator_json)
            else:
                self._touch(token)
            self._blob_tokens[key] = token
            self._blob_tokens.move_to_end(key)
            while len(self._blob_tokens) > self.blob_cache_size:
                self._blob_tokens.popitem(last=False)
            self._remember_blob(token, resolver_id, source)
        return token

    async def _new_token(
        self, ref: str, resolver_id: str, source: AudioSource, locator_json: str | None
    ) -> str:
        mime = source.mime if isinstance(source.mime, str) and source.mime else None
        mime = mime or MIME_TYPES.get(str(source.ext), "application/octet-stream")
        for _attempt in range(3):
            token = secrets.token_urlsafe(16)
            if locator_json is None:
                self._log.warning("%s: source has no storable locator; token kept in memory", ref)
                return token
            now = self._clock.time()
            try:
                await self._db.execute(
                    "INSERT INTO blobs (token, track_ref, resolver, locator, size, ext, mime,"
                    " created_at, last_used_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        token,
                        ref,
                        resolver_id,
                        locator_json,
                        source.size,
                        source.ext,
                        mime,
                        now,
                        now,
                    ),
                )
            except sqlite3.IntegrityError:
                continue  # a token collision: astronomically unlikely, draw again
            except Exception:
                self._log.exception("could not store the blob token for %s", ref)
            return token
        return secrets.token_urlsafe(16)

    def _remember_blob(self, token: str, resolver_id: str, source: AudioSource) -> None:
        self._blobs[token] = (resolver_id, source)
        self._blobs.move_to_end(token)
        while len(self._blobs) > self.blob_cache_size:
            self._blobs.popitem(last=False)

    def _touch(self, token: str) -> None:
        """Update ``last_used_at`` in the background, at most once a minute per token."""
        now = self._clock.time()
        last = self._touched.get(token)
        if last is not None and now - last < self.touch_interval_s:
            return
        if len(self._touched) > 4 * self.blob_cache_size:
            self._touched.clear()
        self._touched[token] = now
        if self._state == "stopped":
            return
        self._background.spawn(
            self._db.execute("UPDATE blobs SET last_used_at = ? WHERE token = ?", (now, token)),
            name="blob last_used_at",
        )

    async def open_blob(self, token: str) -> AudioSource | None:
        if not isinstance(token, str) or TOKEN_RE.fullmatch(token) is None:
            return None
        hit = self._blobs.get(token)
        if hit is not None:
            self._blobs.move_to_end(token)
            self._touch(token)
            return hit[1]
        row = await self._db.fetchone(
            "SELECT resolver, locator, size, ext FROM blobs WHERE token = ?", (token,)
        )
        if row is None:
            return None
        try:
            locator = json.loads(row["locator"])
        except ValueError:
            return None
        if not isinstance(locator, dict):
            return None
        try:
            if row["resolver"] == STREAM_RESOLVER_ID:
                streamer = self._streamer
                source = None if streamer is None else await streamer.reopen(locator)
            elif row["resolver"] == testtracks.RESOLVER_ID:
                source = await asyncio.to_thread(testtracks.reopen, self._data_dir(), locator)
            else:
                source = await self._resolvers.reopen(row["resolver"], locator)
        except Exception:
            self._log.exception("reopening blob %s failed", token)
            return None
        if source is None:
            return None
        if source.size != row["size"] or source.ext != row["ext"]:
            self._log.warning("blob %s changed since it was handed out; refused", token)
            return None
        self._remember_blob(token, row["resolver"], source)
        self._touch(token)
        return source

    # -- player write-back (core/performance.py) ------------------------------------------

    async def _analysis_of(self, tracks: Sequence[Track]) -> dict[str, PlayerAnalysis]:
        """The players' committed BPM/key analysis of the tracks, where known."""
        if not tracks or not self._config.edge.write_back:
            return {}
        try:
            return await self._performance.analysis_for([t.ref for t in tracks])
        except Exception:
            self._log.exception("looking up the analysis of %d tracks failed", len(tracks))
            return {}

    async def _shown(self, tracks: Sequence[Track]) -> list[Track]:
        """The tracks with the BPM and key their rows show: a match's, then a player's
        analysis, which wins."""
        matched = await self._metadata_of(tracks)
        analysed = await self._analysis_of(tracks)
        if not matched and not analysed:
            return list(tracks)
        return [
            apply_analysis(apply_metadata(t, matched.get(t.ref)), analysed.get(t.ref))
            for t in tracks
        ]

    async def write_performance(
        self,
        track_id: str,
        update: PerformanceUpdate,
        *,
        token: str | None = None,
        peer: str | None = None,
    ) -> WriteResult:
        """A player's ``TrackPerformanceData`` write (``PUT /perf``). No change is
        published: the edge's server tells the other players itself."""
        ref = (await self._known_track(track_id)).ref
        return await self._performance.write_performance(ref, update, token=token, peer=peer)

    async def write_analysis(
        self,
        track_id: str,
        *,
        bpm: float | None,
        key: int | None,
        token: str | None = None,
        peer: str | None = None,
    ) -> AnalysisResult:
        """A player's analysed BPM/key (``PUT /analysis``). A committed change refreshes
        the lists showing the track (a content change, never a track or performance
        change: the server echoes the write itself)."""
        ref = (await self._known_track(track_id)).ref
        result = await self._performance.write_analysis(
            ref, bpm=bpm, key=key, token=token, peer=peer
        )
        if result.changed:
            self._log.info("%s: analysed by a player (%s)", ref, sanitize(peer) or "?")
            self._rows_changed(ref)
        return result

    async def read_performance(
        self, track_id: str, *, token: str | None = None
    ) -> StoredPerformance | None:
        """What a load of ``token``'s audio serves (``GET /perf``, ``/track``). For an
        owned library file the library's own data wins over what players wrote back
        through the hub (the user edits cues in Engine DJ); the hub's record is only
        the fallback when the library holds nothing for that file."""
        if not self._config.edge.write_back:
            return None
        ref = (await self._known_track(track_id)).ref
        if token:
            owned = await self._owned_performance(ref, token)
            if owned is not None:
                return owned
        return await self._performance.read(ref, token=token)

    async def _owned_performance(self, ref: str, token: str) -> StoredPerformance | None:
        """An owned library file's own performance data (the Engine DJ library's beat
        grid, waveform, cues and loops), served when ``token`` hands out that very file.
        Read from the library on each load, never copied into the hub's database; never
        applied to any other file."""
        try:
            row = await self._db.fetchone(
                "SELECT track_ref, resolver, locator, size, ext FROM blobs WHERE token = ?",
                (token,),
            )
            if row is None or row["track_ref"] != ref:
                return None
            locator = json.loads(row["locator"])
        except Exception:
            self._log.exception("write-back: looking up token of %s failed", ref)
            return None
        if not isinstance(locator, dict):
            return None
        owner, key = locator.get(SOURCE_OWNER_KEY), locator.get("track_key")
        if not isinstance(owner, str) or not isinstance(key, str) or owner == _LOCAL_PROVIDER:
            return None
        provider = self._registry.get(owner)
        if not isinstance(provider, PerformanceSource):
            return None
        try:
            perf = await self._registry.call(
                owner,
                "performance",
                lambda p: p.performance(key),  # type: ignore[attr-defined]
            )
        except (ProviderError, TimeoutError) as exc:
            self._log.warning("performance data of %s from %s: %s", ref, owner, exc)
            return None
        if not isinstance(perf, ProviderPerformance):
            return None
        audio_id = audio_identity(str(row["resolver"]), locator, int(row["size"]), str(row["ext"]))
        complete = (
            bool(perf.beat_grid) and bool(perf.overview) and not is_placeholder(perf.overview)
        )
        if not complete and not perf.quick_cues and not perf.loops:
            return None
        return StoredPerformance(
            audio_id=audio_id,
            version=0,
            complete=complete,
            beat_grid=perf.beat_grid if complete else None,
            overview=perf.overview if complete else None,
            quick_cues=perf.quick_cues,
            loops=perf.loops,
            active_on_load_loops=perf.active_on_load_loops,
        )

    # -- PutEvents and unknown RPCs ------------------------------------------------------

    async def record_engine_event(
        self, *, peer: str | None, method: str, payload: bytes, decoded: dict[str, Any] | None
    ) -> None:
        try:
            data = bytes(payload or b"")[: self.max_event_payload]
            payload_json = (
                None if decoded is None else json.dumps(decoded, default=str, ensure_ascii=True)
            )
            await self._db.execute(
                "INSERT INTO engine_events (received_at, peer, method, payload, payload_json)"
                " VALUES (?, ?, ?, ?, ?)",
                (
                    self._clock.time(),
                    sanitize(peer, max_len=200) or None,
                    sanitize(method, max_len=200) or "?",
                    data,
                    payload_json,
                ),
            )
        except Exception as exc:
            self._log.warning("could not record an Engine event (%s)", type(exc).__name__)

    # -- phase 2: background preparation -------------------------------------------------

    async def on_prepare_outcome(self, track: Track, outcome: PrepareOutcome) -> None:
        """``ResolverChain(on_outcome=...)``: reflect a prepare run in Wanted, and
        remember where the audio of a resolved track came from. During a party, the
        Requests list is refreshed too (a request's availability is in its comment)."""
        try:
            await self._prepare_outcome(track, outcome)
        finally:
            await self._party_ref_changed(track.ref, getattr(outcome, "track_ref", None))

    async def _prepare_outcome(self, track: Track, outcome: PrepareOutcome) -> None:
        ref = getattr(outcome, "track_ref", None) or track.ref
        status = getattr(outcome, "status", None)
        if status == "resolved" and ref == track.ref:
            await self._note_source(track, getattr(outcome, "resolver", None))
            try:
                await self._downloads.note_resolved(ref, getattr(outcome, "resolver", None))
            except Exception:
                self._log.exception("could not mark %s downloaded in its lists", ref)
        note = sanitize(getattr(outcome, "note", None), max_len=_MAX_NOTE_CHARS) or None
        new: WantedStatus
        if status == "resolved":
            new, note = "resolved", None
        elif status == "retrying":
            new = "preparing"
        elif status in ("gave_up", "not_acquirable"):
            new = "failed"
        else:
            self._log.warning("unknown prepare outcome %r for %s", status, ref)
            return
        try:
            entry = await self._wanted.get(ref)
            if entry is None:
                return
            await self._wanted.set_status(ref, new, note)
        except Exception:
            self._log.exception("could not update Wanted for %s", ref)
            return
        if new == "resolved":
            self._wanted_changed()

    # -- party mode (hub/party): the Requests playlist and PartyCore -----------------------

    def set_party(self, source: RequestsSource | None, *, title: str) -> None:
        """Party mode on (``source``: the party's Requests) or off (None). The tree is
        rebuilt: the Requests playlist, titled ``title`` (``[party] playlist_title``),
        comes first while a party is set."""
        self._party = source
        self._party_title = sanitize(title) or REQUESTS_TITLE
        self.party_changed()

    async def _requests_entry(self) -> tuple[str, int] | None:
        """``(title, rows)`` of the Requests playlist for the tree; None without a party.
        A party that cannot count shows an empty list rather than no tree at all."""
        party = self._party
        if party is None:
            return None
        count = 0
        try:
            async with asyncio.timeout(self.party_timeout_s):
                value = await party.player_count()
            if isinstance(value, int) and not isinstance(value, bool):
                count = value
        except TimeoutError:
            self._log.warning("the party did not count its requests in time")
        except Exception:
            self._log.exception("could not count the party's requests")
        return self._party_title, count

    async def _requests_rows(self) -> list[PlayerRow]:
        """The Requests playlist's rows in queue order; empty without a party or when the
        party fails (a player's list never fails for it)."""
        party = self._party
        if party is None:
            return []
        try:
            async with asyncio.timeout(self.party_timeout_s):
                rows = await party.player_list()
            listed = [row for row in rows if isinstance(getattr(row, "ref", None), str)]
            self._party_refs.update(row.ref for row in listed)
            return listed
        except TimeoutError:
            self._log.warning("the party did not list its requests in time")
        except Exception:
            self._log.exception("could not list the party's requests")
        return []

    async def _party_loaded(self, ref: str, peer: str | None) -> None:
        """Tell the party a player loaded ``ref`` (a request is played). It runs in the
        background and is waited for briefly: a slow party never holds up the player."""
        party = self._party
        if party is None:
            return
        try:
            task = self._background.spawn(
                self._tell_party_loaded(party, ref, peer), name=f"party: {ref} loaded"
            )
            await asyncio.wait({task}, timeout=self.party_timeout_s)
        except Exception:
            self._log.exception("could not tell the party about the load of %s", ref)

    async def _tell_party_loaded(self, party: RequestsSource, ref: str, peer: str | None) -> None:
        try:
            await party.on_loaded(ref, peer)
        except Exception:
            self._log.exception("the party failed on the load of %s", ref)

    async def _party_ref_changed(self, *refs: object) -> None:
        """Refresh the Requests list when one of ``refs`` is a party's track (one it
        acquired or listed; else its list is read again)."""
        if self._party is None:
            return
        if not any(r in self._party_refs for r in refs):
            await self._requests_rows()
        if any(r in self._party_refs for r in refs):
            self.party_changed()

    def party_changed(self) -> None:
        """``PartyCore``: the Requests list changed. One content change for it, with the
        row changes of the next ``rows_debounce_s``, and the tree's count follows (a count
        is no hierarchy change)."""
        try:
            self._lists_changed(REQUESTS_REF)
            self._mark_tree_dirty()
        except Exception:
            self._log.exception("could not announce the Requests list")

    async def party_shown(self, tracks: Sequence[Track]) -> list[Track]:
        """``PartyCore``: the BPM and key the players' rows show for ``tracks``."""
        return await self._shown(tracks)

    async def party_lookup(self, ref: str) -> Track | None:
        """``PartyCore``: the catalog's track for ``ref``, or None."""
        try:
            return await self._catalog.get(ref)
        except Exception:
            self._log.exception("catalog lookup of %r failed", sanitize(ref, max_len=200))
            return None

    def provider_title(self, provider_id: str) -> str:
        """``PartyCore``: a provider's display name, its id when unknown."""
        try:
            return self._trees.title(provider_id) or provider_id
        except Exception:
            return provider_id

    async def party_availability(self, tracks: Sequence[Track]) -> dict[str, Availability]:
        """``PartyCore``: whether each track's audio is there, from what is known without
        asking a provider or resolver: playable tracks and tracks with a recorded audio
        source are ready, then Wanted says fetching, failed (with its note) or ready, else
        unknown. Batched reads; never raises (unknown for whatever could not be read)."""
        out: dict[str, Availability] = {}
        try:
            await self._availability(tracks, out)
        except Exception:
            self._log.exception("looking up the availability of %d tracks failed", len(tracks))
        unknown = Availability("unknown")
        return {track.ref: out.get(track.ref, unknown) for track in tracks}

    async def _availability(self, tracks: Sequence[Track], out: dict[str, Availability]) -> None:
        ready = Availability("ready")
        pending: list[str] = []
        for track in tracks:
            if track.playable or track.provider == testtracks.TEST_PROVIDER:
                out[track.ref] = ready
            elif _is_utf8(track.ref):  # anything else cannot be in the database
                pending.append(track.ref)
        pending = [ref for ref in dict.fromkeys(pending) if ref not in out]
        if not pending:
            return
        for ref in await self._sources.get_many(pending):
            out[ref] = ready
        rest = [ref for ref in pending if ref not in out]
        for start in range(0, len(rest), _READ_CHUNK):
            chunk = rest[start : start + _READ_CHUNK]
            marks = ",".join("?" * len(chunk))
            rows = await self._db.fetchall(
                f"SELECT ref, status, note FROM wanted WHERE ref IN ({marks})", chunk
            )
            for row in rows:
                status = _AVAILABILITY_OF.get(row["status"])
                if status is None:
                    continue
                note = sanitize(row["note"], max_len=_MAX_NOTE_CHARS) or None
                out[row["ref"]] = Availability(status, note if status == "failed" else None)

    async def party_acquire(self, track: Track) -> Availability:
        """``PartyCore``: a guest requested ``track``. Into the catalog (context
        ``hub/requests``, so its row changes refresh the Requests list); ready when it is
        playable or a resolver has its audio now (asked for ``party_resolve_s`` at most,
        no eager acquisition: the guest page waits); else onto Wanted with its acquisition
        queued at once, whatever ``[resolve] prepare_on_wanted`` says (fetching). Never
        raises: unknown when something failed."""
        try:
            return await self._party_acquire(track)
        except Exception:
            self._log.exception("could not get the requested %s", track.ref)
            return Availability("unknown")

    async def _party_acquire(self, track: Track) -> Availability:
        if len(self._party_refs) > 50_000:
            self._party_refs.clear()  # a backstop; the list read refills it
        self._party_refs.add(track.ref)
        await self._catalog.put_many([track], context=REQUESTS_REF)
        if track.playable:
            return Availability("ready")
        hit = await self._party_resolve(track)
        if hit is not None:
            resolver_id, source = hit
            await self._mark_resolved(track.ref)
            await self._note_source(track, served_by(resolver_id, source))
            return Availability("ready")
        await self._wanted_miss(track, prepare=False)
        try:
            if not self._resolvers.enqueue_prepare(track):
                self._log.info("%s stays on Wanted: the acquisition queue is full", track.ref)
                return Availability("unknown")
        except Exception:
            self._log.exception("could not queue %s for preparation", track.ref)
            return Availability("unknown")
        return Availability("fetching")

    async def _party_resolve(self, track: Track) -> Hit | None:
        """The resolver chain's hit for ``track`` within ``party_resolve_s`` (bounded like
        GetTrack's), or None."""
        budget = max(0.0, min(self.party_resolve_s, self._config.eaas.resolve_budget_ms / 1000))
        try:
            return self._usable(
                await self._bounded(self._resolvers.resolve(track, budget_s=budget), budget),
                track,
            )
        except TimeoutError:
            self._log.warning("the resolver chain overran its %.2f s for %s", budget, track.ref)
        except Exception:
            self._log.exception("resolving the requested %s failed", track.ref)
        return None

    # -- /health -------------------------------------------------------------------------

    async def health(self) -> dict[str, Any]:
        providers: dict[str, dict[str, Any]] = {}
        for pid, status in self._registry.all_health().items():
            providers[pid] = {
                "title": self._registry.title(pid),
                "status": status.status.value,
                "reason": status.reason,
            }
        for pid, reason in self._registry.skipped().items():
            providers.setdefault(
                pid, {"title": self._trees.title(pid), "status": "down", "reason": reason}
            )
        resolvers: dict[str, Any] = {"ids": list(self._resolvers.ids())}
        stats = getattr(self._resolvers, "stats", None)
        if callable(stats):
            try:
                resolvers["stats"] = stats()
            except Exception:
                self._log.exception("resolver stats failed")
        counts: dict[str, int | None] = {"wanted": None, "history": None, "downloads": None}
        try:
            counts["wanted"] = await self._wanted.count()
            counts["history"] = len(await self._history.list())
            counts["downloads"] = len(await self._downloads.lists())
        except Exception:
            self._log.exception("health counts failed")
        server = self._config.server
        return {
            "version": __version__,
            "library": {"id": server.library_id, "title": server.display_name},
            "providers": providers,
            "resolvers": resolvers,
            "counts": counts,
            "tree": self._trees.info(),
            "background": self._background.active,
        }
