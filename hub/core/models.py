"""Normalized models shared by the core, the providers and the resolvers.

Nothing here knows about protobuf or Engine. The provider-facing models (Track, Node, ...)
are what plugins produce. The edge-facing view models at the bottom (TreeNode, TrackView,
...) are what the core hands to the edge through the bridge (``hub/bridge``); hub-edge maps them
onto wire messages (``edge/backend``) and adds no logic of its own.

Canonical references:

- a track is ``"{provider}:{key}"``  (``track_ref``)
- a node is  ``"{provider}/{key}"``  (``node_ref``)

Provider ids match ``PROVIDER_ID_RE`` and never contain ``:`` or ``/``, so the first
separator after the id tells the two kinds apart even when keys contain either character.
The reserved provider id ``hub`` owns the hub's own nodes (Search History, Wanted, the
per-provider top-level folders).
"""

from __future__ import annotations

import re
from datetime import date, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

PROVIDER_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
HUB_PROVIDER = "hub"


def track_ref(provider: str, key: str) -> str:
    return f"{provider}:{key}"


def node_ref(provider: str, key: str) -> str:
    return f"{provider}/{key}"


def split_track_ref(ref: str) -> tuple[str, str]:
    provider, sep, key = ref.partition(":")
    if not sep or not PROVIDER_ID_RE.match(provider):
        raise ValueError(f"not a track ref: {ref!r}")
    return provider, key


def split_node_ref(ref: str) -> tuple[str, str]:
    provider, sep, key = ref.partition("/")
    if not sep or not PROVIDER_ID_RE.match(provider):
        raise ValueError(f"not a node ref: {ref!r}")
    return provider, key


# --------------------------------------------------------------------------------------
# Provider-facing models
# --------------------------------------------------------------------------------------


class Capability(StrEnum):
    SEARCH = "search"  # free-text track search
    BROWSE = "browse"  # a tree of folders and playlists
    LOOKUP = "lookup"  # refresh one track's metadata by key
    ARTWORK = "artwork"  # fetch cover images
    RESOLVE = "resolve"  # phase 2: return playable audio
    MIRROR = "mirror"  # phase 2: write playlists to a streaming service


class ArtworkRef(BaseModel):
    """Where a provider can fetch a cover image. The core treats it as opaque.

    ``key`` must be stable for the same image: the core caches thumbnails under
    ``(provider, key)`` for 30 days.
    """

    model_config = ConfigDict(frozen=True)

    provider: str
    key: str
    url: str | None = None


class Track(BaseModel):
    provider: str
    key: str  # provider-native id: YouTube video id, Beatport track id, Spotify URI, ...
    title: str
    artists: list[str] = Field(default_factory=list)
    mix: str | None = None  # "Extended Mix", "Edit", "VIP"
    remixers: list[str] = Field(default_factory=list)
    album: str | None = None
    label: str | None = None
    genre: str | None = None
    sub_genre: str | None = None
    bpm: float | None = None
    key_camelot: str | None = None  # "8A"
    key_text: str | None = None  # "A min"
    duration_ms: int | None = None
    release_date: date | None = None
    isrc: str | None = None
    artwork: ArtworkRef | None = None
    web_url: str | None = None
    playable: bool = False  # phase 1: True only for Local
    extras: dict[str, Any] = Field(default_factory=dict)

    @property
    def ref(self) -> str:
        return track_ref(self.provider, self.key)


class Node(BaseModel):
    """A folder or playlist in Engine's tree.

    ``key`` is provider-scoped. Qualify it with the owner whenever the provider's own ids
    are only unique per user, for example ``"playlist:<owner>/<slug>"``.

    - ``folder``: has child nodes (and may also hold tracks of its own).
    - ``playlist``: holds tracks only.
    - ``search``: a saved search; behaves like a playlist.
    """

    provider: str
    key: str
    title: str
    kind: Literal["folder", "playlist", "search"]
    track_count: int | None = None
    has_children: bool = False

    @property
    def ref(self) -> str:
        return node_ref(self.provider, self.key)


FilterField = Literal["genre", "artist", "album", "bpm", "key"]


class TrackFilter(BaseModel):
    """One browse-column filter from Engine: OR within ``values``, AND across filters."""

    field: FilterField
    values: list[str]


class SearchQuery(BaseModel):
    text: str  # what the user typed, trimmed and sanitized
    normalized: str  # core-normalized form (core/text.normalize_query); the cache key
    limit: int = 50
    filters: list[TrackFilter] = Field(default_factory=list)


class SearchPage(BaseModel):
    tracks: list[Track] = Field(default_factory=list)
    total: int | None = None  # provider-side total, when known
    partial: bool = False  # e.g. one of the provider's backends failed
    cache_ttl_s: float | None = None  # override the core's default TTL for this result


class PageRequest(BaseModel):
    offset: int = 0
    limit: int = 500


class NodePage(BaseModel):
    nodes: list[Node] = Field(default_factory=list)  # child folders and playlists
    tracks: list[Track] = Field(default_factory=list)  # this node's own tracks, per PageRequest
    total_tracks: int | None = None
    next_offset: int | None = None  # set when more tracks exist past this page
    cache_ttl_s: float | None = None  # e.g. Beatport charts ask for 6 h, local data for 60 s


class SourceList(BaseModel):
    """What a provider read behind a link (``list_from_url``, for ``hub get``): a playlist,
    chart, release, album, video or single track, with its tracks in source order.

    ``key`` names the list within its provider (``"chart:906807"``, ``"album:<id>"``); the
    same link always gives the same key.
    """

    provider: str
    kind: str  # "playlist", "chart", "release", "album", "track", "video"
    key: str
    title: str
    url: str
    tracks: list[Track] = Field(default_factory=list)


class HealthStatus(StrEnum):
    OK = "ok"
    DEGRADED = "degraded"
    DOWN = "down"


class ProviderHealth(BaseModel):
    status: HealthStatus = HealthStatus.OK
    reason: str | None = None
    checked_at: datetime | None = None


# --------------------------------------------------------------------------------------
# Edge-facing view models (core -> bridge -> hub-edge)
# --------------------------------------------------------------------------------------


class LibraryInfo(BaseModel):
    id: str
    title: str


class TreeNode(BaseModel):
    """One ``PlaylistMetadata``. Top-level entries of GetLibrary are rendered directly."""

    wire_id: str
    title: str
    track_count: int | None = None
    children: list[TreeNode] = Field(default_factory=list)
    smart: bool = False  # LIST_TYPE_SMART instead of LIST_TYPE_PLAY


class TrackView(BaseModel):
    """One row exactly as Engine should display it.

    The core has already applied the provider tag, the key format and every other display
    rule; wire.py only sanitizes strings and copies fields.
    """

    wire_id: str
    ref: str
    title: str
    artist: str | None = None
    album: str | None = None
    genre: str | None = None
    label: str | None = None
    comment: str | None = None
    remixer: str | None = None
    composer: str | None = None
    key: str | None = None
    bpm: float | None = None
    length_seconds: int | None = None
    year: int | None = None
    rating: int | None = None  # 0..100, 20 per star
    date_added: datetime | None = None
    artwork: bytes | None = None  # small JPEG; only the first N rows of a list carry it
    # Engine's key index (0 = 8B, 1 = 8A, ... 23 = 7A; core/engine_values.py); None when
    # the key is unknown. ``key`` is the same key as display text.
    key_index: int | None = Field(default=None, ge=0, le=23)
    # Handle of this row's cover thumbnail for ``CoreAPI.artwork_by_id`` (rows past the
    # first N fetch it on demand): it changes whenever the image does, so an edge may
    # cache thumbnails by it. None when the track has no cover (or is known to have none).
    artwork_id: str | None = None


class MediaInfo(BaseModel):
    """Audio the core can serve for a track: ``token`` is a blob token (a database key,
    never a path), ``size`` the exact byte count."""

    token: str = Field(pattern=r"^[A-Za-z0-9_-]{8,64}$")
    ext: Literal["mp3", "m4a", "flac", "wav", "aiff", "ogg"]
    size: int = Field(gt=0, le=0xFFFFFFFF)


class TrackDetail(BaseModel):
    """One track's row, plus its audio when the caller asked to resolve it and a resolver
    has it (GetTrack). ``media`` None after a resolve means the track went to Wanted."""

    track: TrackView
    media: MediaInfo | None = None


class TrackBlobInfo(BaseModel):
    """Everything GetTrack answers with."""

    url: str = Field(min_length=1)  # logical Windows-style path, "<C:\\hub\\<token>.flac>"
    # Exact byte count. Engine rejects 0 and the wire field is a uint32; the core also
    # enforces the 250,000,000-byte per-file cap before building this.
    file_size: int = Field(gt=0, le=0xFFFFFFFF)
    track: TrackView


class SearchFilterOptions(BaseModel):
    genres: list[str] = Field(default_factory=list)
    artists: list[str] = Field(default_factory=list)
    albums: list[str] = Field(default_factory=list)
    bpms: list[str] = Field(default_factory=list)
    keys: list[str] = Field(default_factory=list)


SortFieldName = Literal[
    "title",
    "artist",
    "album",
    "bpm",
    "genre",
    "comment",
    "label",
    "length",
    "key",
    "rating",
    "year",
    "playlist_order",
    "date_added",
]


class SortSpec(BaseModel):
    field: SortFieldName
    descending: bool = False
