"""Bridge API v1 payloads (docs/bridge-api.md) and the mapping from the core's view models.

Responses are built from ``TrackView`` / ``TreeNode`` (already display-ready: provider
tag, mix and display rules applied) and only reshaped here: missing strings become ``""``,
missing numbers ``0``, except ``bpm`` (``null`` when unknown) and ``key`` (-1).

Requests ignore fields they do not know, so a newer edge can talk to an older core.
"""

from __future__ import annotations

import base64
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, cast

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from hub.core.models import (
    FilterField,
    MediaInfo,
    SearchFilterOptions,
    SortFieldName,
    TrackView,
    TreeNode,
)
from hub.core.text import sanitize

# Column names in /search, /filters and sorts (Engine DJ's EaasTrackColumn).
COLUMNS: frozenset[str] = frozenset(
    {
        "title",
        "artist",
        "album",
        "length",
        "key",
        "comment",
        "bpm",
        "genre",
        "label",
        "year",
        "date_added",
        "filename",
        "rating",
        "composer",
        "remixer",
        "playlist_order",
    }
)
# Columns Engine filters on (its SearchFilterField), and those the core can sort by.
FILTER_COLUMNS: frozenset[str] = frozenset({"genre", "artist", "album", "bpm", "key"})
SORT_COLUMNS: frozenset[str] = frozenset(
    {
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
    }
)

MEDIA_ROOT = "C:/hub/"  # media paths are "C:/hub/<token>.<ext>", forward slashes


def media_path(token: str, ext: str) -> str:
    return f"{MEDIA_ROOT}{token}.{ext}"


# --------------------------------------------------------------------------------------
# Admin requests (hub get; hub/runfile.py has the token)
# --------------------------------------------------------------------------------------


class AdminGetRequest(BaseModel):
    """``POST /admin/get``: read these links; submit them, or with ``dry_run`` only say
    what they hold."""

    model_config = ConfigDict(extra="ignore")

    urls: list[str] = Field(min_length=1, max_length=100)
    name: str | None = Field(default=None, max_length=500)
    dry_run: bool = False


class AdminRemoveRequest(BaseModel):
    """``POST /admin/get/remove``: a list's name, id or link."""

    model_config = ConfigDict(extra="ignore")

    name: str = Field(min_length=1, max_length=2000)


# --------------------------------------------------------------------------------------
# Responses
# --------------------------------------------------------------------------------------


class BridgeMedia(BaseModel):
    path: str = Field(pattern=r"^C:/hub/[A-Za-z0-9_-]{8,64}\.(mp3|m4a|flac|wav|aiff|ogg)$")
    size: int = Field(gt=0, le=250_000_000)


class BridgeTrack(BaseModel):
    number: int = Field(gt=0)
    title: str = ""
    artist: str = ""
    album: str = ""
    genre: str = ""
    comment: str = ""
    label: str = ""
    composer: str = ""
    remixer: str = ""
    filename: str = ""
    key: int = Field(default=-1, ge=-1, le=23)  # Engine's key index; -1 unknown
    rating: int = Field(default=0, ge=0, le=100)  # 20 per star
    year: int = Field(default=0, ge=0)
    length: int = Field(default=0, ge=0)  # seconds
    bpm: float | None = None
    date_added: str = ""  # RFC 3339 UTC, "2026-10-24T18:01:02Z"; "" when unknown
    artwork_b64: str | None = None  # inline JPEG, first rows of a list or search only
    # For /artwork/<artwork_id>; changes whenever the image does; "" when there is none.
    artwork_id: str = ""
    media: BridgeMedia | None = None  # /track with purpose "get_track" only


class BridgePlaylist(BaseModel):
    id: str
    title: str
    children: list[BridgePlaylist] = Field(default_factory=list)


class InfoResponse(BaseModel):
    library_uuid: str
    name: str
    version: str


class PlaylistsResponse(BaseModel):
    playlists: list[BridgePlaylist]


class TracksResponse(BaseModel):
    tracks: list[BridgeTrack]


class TrackResponse(BaseModel):
    track: BridgeTrack


class FiltersResponse(BaseModel):
    genres: list[str] = Field(default_factory=list)
    artists: list[str] = Field(default_factory=list)
    albums: list[str] = Field(default_factory=list)
    bpms: list[str] = Field(default_factory=list)  # rounded integers, "128"
    keys: list[str] = Field(default_factory=list)  # decimal Engine key indexes, "1"


ChangeKind = Literal["hierarchy", "content", "tracks"]


class BridgeChange(BaseModel):
    kind: ChangeKind
    playlist_ids: list[str] = Field(default_factory=list)  # "0" is the collection
    numbers: list[int] = Field(default_factory=list)


class ChangesResponse(BaseModel):
    seq: int = Field(ge=0)
    changes: list[BridgeChange] = Field(default_factory=list)


class ErrorResponse(BaseModel):
    error: str


# --------------------------------------------------------------------------------------
# Requests
# --------------------------------------------------------------------------------------


class _Request(BaseModel):
    model_config = ConfigDict(extra="ignore")


class ListRequest(_Request):
    id: str = ""  # "" (or "0") is the collection

    @field_validator("id", mode="before")
    @classmethod
    def _id_text(cls, value: Any) -> Any:
        if value is None:
            return ""
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
        return value


def _known_column(value: str) -> str:
    if value not in COLUMNS:
        raise ValueError(f"unknown column {value!r}")
    return value


Column = Annotated[str, AfterValidator(_known_column)]


class FilterSpec(_Request):
    column: Column
    values: list[str] = Field(default_factory=list)


class SortSpecIn(_Request):
    column: Column
    desc: bool = False


class SearchRequest(_Request):
    text: str = ""
    fields: list[Column] = Field(default_factory=list)
    filters: list[FilterSpec] = Field(default_factory=list)
    sorts: list[SortSpecIn] = Field(default_factory=list)

    @field_validator("text", mode="before")
    @classmethod
    def _text(cls, value: Any) -> Any:
        return "" if value is None else value


class TrackRequest(_Request):
    number: int = Field(gt=0)
    purpose: Literal["get_track", "lookup"] = "lookup"


class LoadingRequest(_Request):
    number: int = Field(gt=0)
    peer: str = ""

    @field_validator("peer", mode="before")
    @classmethod
    def _peer(cls, value: Any) -> Any:
        return "" if value is None else value


# --------------------------------------------------------------------------------------
# Mapping
# --------------------------------------------------------------------------------------


def rfc3339(when: datetime | None) -> str:
    if when is None:
        return ""
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _text(value: str | None) -> str:
    return sanitize(value)


def bridge_track(view: TrackView, media: MediaInfo | None = None) -> BridgeTrack:
    """One ``BridgeTrack`` from a core row (``view.wire_id`` is the track's number)."""
    number = int(view.wire_id)
    rating = view.rating if view.rating is not None and 0 <= view.rating <= 100 else 0
    return BridgeTrack.model_construct(
        number=number,
        title=_text(view.title),
        artist=_text(view.artist),
        album=_text(view.album),
        genre=_text(view.genre),
        comment=_text(view.comment),
        label=_text(view.label),
        composer=_text(view.composer),
        remixer=_text(view.remixer),
        filename="",
        key=view.key_index if view.key_index is not None else -1,
        rating=rating,
        year=view.year if view.year is not None and view.year > 0 else 0,
        length=view.length_seconds if view.length_seconds is not None else 0,
        bpm=view.bpm,
        date_added=rfc3339(view.date_added),
        artwork_b64=base64.b64encode(view.artwork).decode("ascii") if view.artwork else None,
        artwork_id=view.artwork_id or "",
        media=(
            None
            if media is None
            else BridgeMedia.model_construct(
                path=media_path(media.token, media.ext), size=media.size
            )
        ),
    )


def bridge_tracks(views: Sequence[TrackView]) -> list[BridgeTrack]:
    return [
        bridge_track(view) for view in views if view.wire_id.isascii() and view.wire_id.isdigit()
    ]


def bridge_playlist(node: TreeNode) -> BridgePlaylist:
    return BridgePlaylist.model_construct(
        id=node.wire_id,
        title=_text(node.title),
        children=[bridge_playlist(child) for child in node.children],
    )


def bridge_filters(options: SearchFilterOptions) -> FiltersResponse:
    return FiltersResponse(
        genres=list(options.genres),
        artists=list(options.artists),
        albums=list(options.albums),
        bpms=list(options.bpms),
        keys=list(options.keys),
    )


def filter_field(column: str) -> FilterField | None:
    """The core's filter field for a filter column, or None for a column Engine never
    filters on."""
    return cast(FilterField, column) if column in FILTER_COLUMNS else None


def sort_field(column: str) -> SortFieldName | None:
    return cast(SortFieldName, column) if column in SORT_COLUMNS else None
