"""The interface the Engine-facing edge calls: hub-edge (Go, ``edge/``) through the loopback
bridge (``hub/bridge``, docs/bridge-api.md). Nothing else in the core is
visible to the edge.

Contract shared by every method:

- **Engine never waits.** Each call returns within its ``budget_s`` (seconds; None means
  the config default), answering from cache or with partial results. Provider calls that
  are still running at the deadline keep going in the background and land in the cache.
- **No stack traces cross this line.** Only the ``CoreError`` subclasses below are
  raised on purpose; anything else is a bug that the edge logs and maps to INTERNAL.
- All strings in returned models are already display-ready; the edge only sanitizes and
  maps them onto wire messages.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from hub.core.models import (
    LibraryInfo,
    SearchFilterOptions,
    SortSpec,
    TrackBlobInfo,
    TrackDetail,
    TrackFilter,
    TrackView,
    TreeNode,
)
from hub.core.performance import (
    AnalysisResult,
    PerformanceUpdate,
    StoredPerformance,
    WriteResult,
)
from hub.resolve.base import AudioSource


class CoreError(Exception):
    """Base for errors the core raises on purpose."""


class UnknownId(CoreError):
    """A wire id the hub never allocated (or a library id that is not ours)."""


class ArtworkNotReady(CoreError):
    """``artwork_by_id``: the thumbnail is still being made; ask again in a moment."""


class TrackUnavailable(CoreError):
    """GetTrack on a track with no audio. The core has already added it to Wanted."""

    def __init__(self, ref: str, reason: str = "no audio source") -> None:
        super().__init__(f"{ref}: {reason}")
        self.ref = ref
        self.reason = reason


class CoreAPI(Protocol):
    async def libraries(self) -> list[LibraryInfo]:
        """GetLibraries: exactly one library."""
        ...

    async def library_tree(self, library_id: str | None) -> list[TreeNode]:
        """GetLibrary: the top-level entries (Search History, Wanted, History, Downloads,
        one folder per provider), each with its children nested. Never a single root node.
        Answers from the materialized tree; stale data is served while a refresh runs.

        Raises ``UnknownId`` when ``library_id`` is set and is not ours.
        """
        ...

    async def list_tracks(
        self,
        playlist_id: str | None,
        *,
        page_size: int | None = None,
        filters: Sequence[TrackFilter] = (),
        sort: Sequence[SortSpec] = (),
        budget_s: float | None = None,
    ) -> list[TrackView]:
        """GetTracks for one playlist; no ``playlist_id`` (or ``""`` / ``"0"``) is Engine's
        collection (``browse.collection``). ``filters`` use Engine's values (key as a
        decimal key index, BPM as a rounded integer). At most ``browse.max_tracks_per_list``
        rows; the first ``browse.artwork_rows`` carry artwork. An unknown playlist id
        yields ``[]``."""
        ...

    async def search(
        self,
        query: str,
        *,
        page_size: int | None = None,
        filters: Sequence[TrackFilter] = (),
        sort: Sequence[SortSpec] = (),
        budget_s: float | None = None,
    ) -> list[TrackView]:
        """SearchTracks: federated search under one hard deadline, merged and deduped, in
        the core's ranking unless ``sort`` asks for another order. ``filters`` use Engine's
        values. Queries shorter than ``search.min_query_chars`` yield ``[]``."""
        ...

    async def search_filters(
        self, query: str | None, *, budget_s: float | None = None
    ) -> SearchFilterOptions:
        """GetSearchFilters: distinct genres, artists, albums, BPMs (rounded integers) and
        keys (decimal Engine key indexes) of a search's results, or of the collection when
        the query is empty, as Engine's browse columns take them."""
        ...

    async def get_track(self, track_id: str, *, budget_s: float | None = None) -> TrackBlobInfo:
        """GetTrack: answered from known data only, never fetching anything itself.

        Raises ``UnknownId`` for an id the hub never allocated, and ``TrackUnavailable``
        (after adding the track to Wanted) when no resolver has audio for it.
        """
        ...

    async def track_detail(
        self, track_id: str, *, resolve: bool, budget_s: float | None = None
    ) -> TrackDetail:
        """One track's row. With ``resolve`` (GetTrack) also its audio, found within the
        budget by the resolver chain (then the eager path); without audio ``media`` is
        None and the track is already in Wanted with acquisition queued. Raises
        ``UnknownId`` for an id the hub never handed out."""
        ...

    async def artwork_by_id(
        self, artwork_id: str, *, budget_s: float | None = None
    ) -> bytes | None:
        """The cover thumbnail (small JPEG) behind a row's ``TrackView.artwork_id``, from
        cache or fetched within the budget (a fetch still running keeps going in the
        background). None when there is none, or no longer under that id (an id always
        names the same image). Raises ``ArtworkNotReady`` while it is still being made
        (the lists showing it are refreshed once it is) and ``UnknownId`` for an id the
        hub never made."""
        ...

    async def track_loading(self, track_id: str, *, peer: str | None) -> None:
        """A player loaded a track onto a deck (after a successful GetTrack); it goes into
        today's History playlist. Raises ``UnknownId`` for an unknown track id."""
        ...

    async def library_uuid(self) -> str:
        """The library's database UUID (lowercase, stable across restarts): the second half
        of every Engine track id ``"<n> <uuid>"``."""
        ...

    async def open_blob(self, token: str) -> AudioSource | None:
        """The AudioSource behind a blob token from ``TrackBlobInfo.url``, or None. The
        token is untrusted input: it is only ever used as a database key."""
        ...

    async def record_engine_event(
        self, *, peer: str | None, method: str, payload: bytes, decoded: dict[str, Any] | None
    ) -> None:
        """Store a raw PutEvents payload or an unknown RPC call for later analysis."""
        ...

    async def write_performance(
        self,
        track_id: str,
        update: PerformanceUpdate,
        *,
        token: str | None = None,
        peer: str | None = None,
    ) -> WriteResult:
        """A player's beat grid, waveforms, cues and loops (PutEvents through the edge's
        ``library.Writer``), stored for the audio ``token`` names (the media that player
        got) with Engine DJ's replacement rules (``core/performance.py``). Publishes no
        change: the edge's server tells the other players itself. ``UnknownId`` for an
        unknown track id."""
        ...

    async def write_analysis(
        self,
        track_id: str,
        *,
        bpm: float | None,
        key: int | None,
        token: str | None = None,
        peer: str | None = None,
    ) -> AnalysisResult:
        """A player's analysed tempo and key (Engine key index): committed once that
        audio's analysis is real, then shown on the track's rows (a content change of the
        lists showing it, never a track change). ``UnknownId`` for an unknown track id."""
        ...

    async def read_performance(
        self, track_id: str, *, token: str | None = None
    ) -> StoredPerformance | None:
        """What a GetTrack of ``token``'s audio serves (without a token: the track's latest
        write), or None. ``UnknownId`` for an unknown track id."""
        ...

    def subscribe_changes(self) -> ChangeSubscription:
        """Change feed for EventStream ``push`` mode: playlist wire ids whose content
        changed (late search results, refreshed provider lists; ``"0"`` is the collection)
        and tree changes."""
        ...

    async def health(self) -> dict[str, Any]:
        """JSON-able status for ``/health``: providers, counts, versions. No secrets."""
        ...


@dataclass(frozen=True)
class ChangeBatch:
    hierarchy_changed: bool = False  # the tree itself changed (new playlist, renamed folder)
    playlist_ids: tuple[str, ...] = ()  # wire ids of playlists whose tracks changed
    track_ids: tuple[str, ...] = ()  # wire ids of tracks whose metadata changed


class ChangeSubscription(Protocol):
    """An async iterator of change batches. ``close()`` unsubscribes."""

    def __aiter__(self) -> ChangeSubscription: ...

    async def __anext__(self) -> ChangeBatch: ...

    def close(self) -> None: ...
