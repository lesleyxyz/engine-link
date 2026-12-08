"""What the party's parts exchange (docs/party.md).

- The JSON bodies of the HTTP API: ``web.py`` serves them, the pages in ``static/`` read
  them. Times are Unix seconds (floats); BPMs have one decimal; keys are Camelot ("8A").
- ``PartyError``: every refusal the guest or DJ page can get, with its HTTP status.
- ``PartyApi``: what the web layer calls (``service.PartyService`` implements it).
- ``PartyCore``: what the party needs from the hub core (``HubCore`` implements it).
- ``RequestsSource``: what the hub core needs from the party (``PartyService``).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from hub.core.models import Track

RequestStatus = Literal["queued", "played", "declined", "withdrawn"]
AvailabilityStatus = Literal["ready", "fetching", "failed", "unknown"]
TunnelMode = Literal["quick", "named", "off"]
TunnelState = Literal["off", "starting", "up", "down", "error"]
KeyRelation = Literal["same", "adjacent", "relative", "diagonal", "clash"]
FitLabel = Literal["great", "good", "ok", "clash", "unknown"]
DjRequestAction = Literal["decline", "restore", "played", "unplay", "pin", "unpin", "remove"]
DjGuestAction = Literal["block", "unblock"]
DjSessionAction = Literal["pause", "resume", "announce", "rename", "new"]

# Cookie names. The guest cookie holds the guest's token (the database keeps only its
# SHA-256); the DJ cookie holds the DJ token.
GUEST_COOKIE = "party_guest"
DJ_COOKIE = "party_dj"

# ---------------------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------------------

ErrorCode = Literal[
    "bad_request",  # malformed body or parameter
    "bad_name",  # empty, too long, or a blocked word
    "bad_message",  # too long, or a blocked word
    "bad_code",  # the party code is missing or wrong (scan the QR code)
    "not_joined",  # no guest cookie, or a guest of an earlier party
    "blocked",  # the DJ blocked this guest
    "paused",  # the DJ paused requests
    "limit_open",  # max_open_per_guest requests are waiting to be played
    "cooldown",  # too soon after this guest's last request (retry_after_s)
    "rate_limited",  # too many searches or calls (retry_after_s)
    "unknown_track",  # not a track from a recent search: search again
    "already_played",  # played tonight already
    "declined",  # the DJ passed on this one tonight
    "not_found",  # unknown request or guest
    "forbidden",  # not this guest's to change; DJ endpoints without the DJ token
    "conflict",  # a DJ action that does not apply to the request's status
]

STATUS_OF: dict[str, int] = {
    "bad_request": 400,
    "bad_name": 400,
    "bad_message": 400,
    "bad_code": 403,
    "not_joined": 401,
    "blocked": 403,
    "paused": 409,
    "limit_open": 429,
    "cooldown": 429,
    "rate_limited": 429,
    "unknown_track": 404,
    "already_played": 409,
    "declined": 409,
    "not_found": 404,
    "forbidden": 403,
    "conflict": 409,
}


class PartyError(Exception):
    """A refusal with a message fit for the guest (or DJ) page. The web layer answers
    ``{"error": message, "code": code, "retry_after_s": n}`` with ``status`` (and a
    ``Retry-After`` header when ``retry_after_s`` is set)."""

    def __init__(
        self, code: ErrorCode, message: str, *, retry_after_s: float | None = None
    ) -> None:
        super().__init__(message)
        self.code: ErrorCode = code
        self.message = message
        self.retry_after_s = retry_after_s

    @property
    def status(self) -> int:
        return STATUS_OF[self.code]


# ---------------------------------------------------------------------------------------
# Guest page
# ---------------------------------------------------------------------------------------


class GuestTrack(BaseModel):
    """One search result on the guest page."""

    ref: str  # an opaque handle of the track (stable per hub run); POST /api/requests names it
    title: str  # with the mix: "Shine On (Extended Mix)"
    artist: str  # "Artist A, Artist B"
    bpm: float | None = None
    key: str | None = None  # Camelot, "8A"
    length_s: int | None = None
    art: str | None = None  # an https:// cover image URL, or None
    source: str  # "DJ's library", "Beatport", "Spotify", "YouTube", ...
    ready: bool = False  # its audio is there already (the DJ's library, the cache)
    explicit: bool = False
    # Requested tonight already: that request, its status and its votes.
    request_id: int | None = None
    request_status: RequestStatus | None = None
    votes: int = 0


class GuestRequest(BaseModel):
    """One request as a guest sees it. Withdrawn requests are never shown to guests."""

    id: int
    ref: str
    title: str
    artist: str
    bpm: float | None = None
    key: str | None = None
    length_s: int | None = None
    art: str | None = None
    source: str
    status: RequestStatus
    ready: bool = False
    votes: int = 1  # its supporters: requesters plus upvotes
    position: int | None = None  # 1-based place in the queue; queued requests only
    requested_by: list[str] = Field(default_factory=list)  # names, at most 3 (show_requesters)
    more_requesters: int = 0  # requesters beyond those
    message: str | None = None  # this guest's own message; everyone's with show_messages
    mine: bool = False  # this guest requested it
    voted: bool = False  # this guest supports it (requested or upvoted)
    dj_note: str | None = None  # the DJ's note when declining; on the guest's own only
    dj_pick: bool = False  # played without a request: the DJ's own choice
    pinned: bool = False  # the DJ put it at the top ("next")
    created_at: float
    played_at: float | None = None


class GuestMe(BaseModel):
    name: str
    open_requests: int  # this guest's requests waiting to be played
    max_open: int
    cooldown_left_s: int = 0  # seconds before this guest may request again
    blocked: bool = False


class GuestState(BaseModel):
    title: str
    session_id: int
    paused: bool = False
    announcement: str | None = None  # the DJ's message to everyone
    code_required: bool
    allow_messages: bool
    max_message_chars: int
    me: GuestMe | None = None  # None: not joined, show the name screen


class SearchAnswer(BaseModel):
    query: str
    tracks: list[GuestTrack]
    pending: bool = False  # providers still answering: ask again in about 1.5 s for more


class RequestAnswer(BaseModel):
    request: GuestRequest
    merged: bool = False  # requested already by someone else: counted as this guest's vote
    state: GuestState


class QueueAnswer(BaseModel):
    state: GuestState
    queue: list[GuestRequest]  # queued, in queue order
    played: list[GuestRequest]  # played tonight, newest first, at most 50
    mine: list[GuestRequest]  # this guest's requests (queued, played, declined), newest first
    now: GuestRequest | None = None  # the request loaded most recently, within 20 minutes


# ---------------------------------------------------------------------------------------
# DJ page
# ---------------------------------------------------------------------------------------


class Fit(BaseModel):
    """How well a track mixes from the reference track (``fit.py``)."""

    score: int = Field(ge=0, le=100)
    label: FitLabel
    # The tempo change needed, in percent of the reference (half and double time count).
    bpm_delta_pct: float | None = None
    key_relation: KeyRelation | None = None


class DjSupporter(BaseModel):
    guest_id: str
    name: str
    kind: Literal["request", "vote"]
    message: str | None = None
    at: float


class DjRequest(BaseModel):
    id: int
    ref: str
    title: str
    artist: str
    bpm: float | None = None
    key: str | None = None
    length_s: int | None = None
    art: str | None = None
    source: str
    status: RequestStatus
    availability: AvailabilityStatus
    availability_note: str | None = None  # why fetching failed
    votes: int
    position: int | None = None  # queued requests only
    pinned: bool = False
    supporters: list[DjSupporter] = Field(default_factory=list)  # oldest first
    fit: Fit | None = None  # against the reference track; None without one
    dj_note: str | None = None
    dj_pick: bool = False  # played without a request
    created_at: float
    played_at: float | None = None


class DjLoad(BaseModel):
    """A track a player loaded onto a deck (the hub's tracks only)."""

    ref: str
    title: str
    artist: str
    bpm: float | None = None
    key: str | None = None
    peer: str | None = None  # the player
    at: float
    request_id: int | None = None  # the request it played, if any


class DjGuest(BaseModel):
    id: str
    name: str
    requests: int  # requests made tonight
    votes: int  # upvotes given tonight
    blocked: bool
    created_at: float
    last_seen_at: float


class TunnelStatus(BaseModel):
    mode: TunnelMode
    state: TunnelState
    url: str | None = None  # the public base URL, "https://..."
    error: str | None = None  # the last problem, for the DJ page
    pid: int | None = None
    since: float | None = None  # when the state last changed


class DjSession(BaseModel):
    id: int
    title: str
    code: str
    started_at: float
    paused: bool = False
    announcement: str | None = None


class DjStats(BaseModel):
    guests: int
    requests: int  # every request tonight, withdrawn ones excepted
    queued: int
    played: int
    declined: int
    votes: int  # upvotes


class DjState(BaseModel):
    session: DjSession
    # What the QR code encodes: "<public url>/?k=<code>" (no code when require_code is
    # off); None while there is no public address (tunnel starting, or off without lan).
    guest_url: str | None = None
    local_guest_url: str  # "http://127.0.0.1:<guest_port>/?k=<code>"
    lan_guest_url: str | None = None  # with lan = true
    tunnel: TunnelStatus
    reference: DjLoad | None = None  # fits are against this load
    loads: list[DjLoad] = Field(default_factory=list)  # newest first, at most 10
    queue: list[DjRequest] = Field(default_factory=list)  # queue order
    played: list[DjRequest] = Field(default_factory=list)  # newest first
    declined: list[DjRequest] = Field(default_factory=list)  # newest first
    guests: list[DjGuest] = Field(default_factory=list)  # newest first
    stats: DjStats


# ---------------------------------------------------------------------------------------
# Interfaces
# ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Availability:
    """Whether a track's audio is there: "ready" (a resolver has it), "fetching" (on
    Wanted, being acquired), "failed" (acquisition gave up; ``note`` says why) or
    "unknown" (nothing asked for it yet)."""

    status: AvailabilityStatus
    note: str | None = None


@dataclass(frozen=True)
class PlayerRow:
    """One row of the Requests playlist: the track and its comment-column text."""

    ref: str
    comment: str | None = None


class PartyCore(Protocol):
    """What the party needs from the hub core (``HubCore`` implements it)."""

    async def party_shown(self, tracks: Sequence[Track]) -> list[Track]:
        """``tracks`` with the BPM and key the players' rows show: a Beatport match's,
        then a player's analysis, win over the provider's own values. Same order."""
        ...

    async def party_acquire(self, track: Track) -> Availability:
        """A guest requested ``track``: record it in the catalog (the Requests list is
        read from there) and get its audio: "ready" when a resolver already has it
        (local, cache), else it goes on Wanted and its acquisition is queued now
        ("fetching"). Never raises for resolver problems."""
        ...

    async def party_availability(self, tracks: Sequence[Track]) -> dict[str, Availability]:
        """Availability by ref, from what is known without asking any provider or
        resolver (playable tracks, audio sources, Wanted). Fast: a few database reads."""
        ...

    async def party_lookup(self, ref: str) -> Track | None:
        """The catalog's track for ``ref``, or None."""
        ...

    def party_changed(self) -> None:
        """The Requests list changed: refresh it on the players (one debounced content
        change; the tree's track count follows)."""
        ...

    def provider_title(self, provider_id: str) -> str:
        """A provider's display name ("Beatport"), its id when unknown."""
        ...


class RequestsSource(Protocol):
    """What the hub core needs from the party (``PartyService`` implements it)."""

    async def player_list(self) -> list[PlayerRow]:
        """The Requests playlist: queued requests in queue order."""
        ...

    async def player_count(self) -> int:
        """How many rows ``player_list`` has."""
        ...

    async def on_loaded(self, ref: str, peer: str | None) -> None:
        """A player loaded ``ref`` onto a deck (``HubCore.track_loading``). Never raises."""
        ...


class PartyApi(Protocol):
    """What the web layer calls (``PartyService`` implements it).

    Guest methods take the guest's cookie token (None when the request carried none) and
    raise ``PartyError``; they never see an IP address. DJ methods are only reachable
    through the DJ server, which checks the DJ token itself."""

    # -- guest -------------------------------------------------------------------------

    async def state(self, token: str | None) -> GuestState: ...

    async def join(self, name: str, code: str | None) -> tuple[str, GuestState]:
        """A new guest of the current party: ``(token for the cookie, state)``."""
        ...

    async def rename(self, token: str | None, name: str) -> GuestState: ...

    async def search(self, token: str | None, text: str) -> SearchAnswer: ...

    async def request(self, token: str | None, ref: str, message: str | None) -> RequestAnswer: ...

    async def vote(self, token: str | None, request_id: int, on: bool) -> GuestRequest: ...

    async def withdraw(self, token: str | None, request_id: int) -> None: ...

    async def queue(self, token: str | None) -> QueueAnswer: ...

    # -- DJ ----------------------------------------------------------------------------

    async def dj_token(self) -> str:
        """The DJ token (persistent across restarts): ``/dj?t=<token>`` signs in."""
        ...

    async def dj_state(self, reference: str | None = None) -> DjState:
        """``reference``: the ref of a recent load to compute fits against; None or
        unknown: the newest load with a BPM or key."""
        ...

    async def dj_request(
        self, request_id: int, action: DjRequestAction, note: str | None = None
    ) -> DjRequest: ...

    async def dj_guest(self, guest_id: str, action: DjGuestAction) -> DjGuest: ...

    async def dj_session(self, action: DjSessionAction, text: str | None = None) -> DjState:
        """``announce``: ``text`` is the announcement (empty clears it); ``rename``: the
        new title; ``new``: a new party (new code, empty queue; ``text`` an optional
        title, else ``[party] title``)."""
        ...

    async def dj_export_csv(self) -> str:
        """Tonight's requests as CSV (time, status, artist, title, BPM, key, votes,
        requesters, messages), for the recap."""
        ...

    async def guest_link(self) -> str | None:
        """What the QR code encodes (``DjState.guest_url``)."""
        ...

    # -- wiring ------------------------------------------------------------------------

    def set_tunnel(self, status: TunnelStatus) -> None:
        """The tunnel's state changed (``tunnel.Tunnel`` calls this)."""
        ...

    def set_local_urls(self, local: str, lan: str | None) -> None:
        """Where the guest server listens: ``http://127.0.0.1:<port>`` and the LAN one."""
        ...
