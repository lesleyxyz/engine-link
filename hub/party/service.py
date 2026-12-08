"""``PartyService``: party mode's rules (docs/party.md). The web layer (``web.py``) calls it
as ``PartyApi``; the hub core reads the Requests playlist from it as ``RequestsSource``.

Parties
    One party is current at a time (``party_sessions.ended_at`` NULL). ``start()`` picks it
    up again, or opens one titled ``[party] title`` with a new six-character code from an
    alphabet without look-alikes (no I, L, O, 0, 1). The DJ's "new" ends it and opens the
    next: earlier guests must join again, their tokens find nobody in the new party.

Guests
    ``join`` checks the code (``require_code``: case-insensitive, constant time) and the
    name (cleaned: control and invisible format characters, at most two combining marks
    in a row, whitespace collapsed; 1 to 24 characters; no ``blocked_words``), then gives
    a random token for the cookie. The database keeps only its SHA-256, which is the
    guest's id. A token of an earlier party, or none, is "not_joined"; a blocked guest may
    read but not write. ``last_seen_at`` is written at most once a minute.

Search
    2 to 80 characters, ``searches_per_minute`` per guest (a sliding window). One query to
    every SEARCH provider (``[party] search_providers`` when set) through the registry, so
    its caches, rate limits and circuit breakers apply, and nothing reaches Search History.
    The answers arriving within ``search_deadline_ms`` are merged across providers
    (``merge_results`` with ``cross_provider``), cut to ``[party] max_results``, given the
    BPM and key the players show (``PartyCore.party_shown``), and without explicit tracks
    when ``hide_explicit``. ``pending`` says a provider was still answering: its fetch goes
    on in the registry's cache, so asking again soon gets it. Every returned track is
    remembered (a bounded memo): a guest can request only those, or a track of the hub's
    catalog (``party_lookup``); the client never supplies metadata.

Requests
    Checked in this order: joined, not blocked, not paused, the message
    (``allow_messages``, ``max_message_chars``, ``blocked_words``), the track. One request
    per song and party: the same ref, or a queued request with the same ISRC or match key
    (folded first artist, title and mix), is the same song. Asking for a queued one adds
    the guest as a requester ("merged"; repeating it changes nothing); a played one is
    "already_played", a declined one "declined" (also when matched through another
    provider's copy); a withdrawn one is queued again. Anything that adds a request for the
    guest counts against ``max_open_per_guest`` (queued requests the guest asked for) and
    ``cooldown_s``. A new request goes to ``PartyCore.party_acquire`` (catalog, resolvers,
    Wanted), which never fails the request, and the players' list is refreshed.
    One lock serializes every change, so two guests asking for the same song at once end
    up as one request with two requesters.

Votes
    A guest supports a request at most once: as a requester or with an upvote. Votes go
    on queued requests only; taking a vote back leaves a 'request' support (withdraw
    that). Withdrawing removes the guest's request; with no supporter left the request
    is withdrawn, and guests never see withdrawn requests.

Queue order
    Pinned first, then votes (supporters), then the oldest. The Requests playlist on the
    players is that queue, each row's comment telling the DJ why it is there:
    ``NEXT · 3 votes · Anna, Tom +1 · for Jan!`` (plain text: the player's font may lack
    emoji). A load on a deck (``on_loaded``) is remembered for the fit hints and, with
    ``mark_played_on_load``, marks the matching queued request played (same ref, ISRC or
    match key).

DJ
    ``dj_state`` is the DJ page: the party, the guest links, the tunnel, the last loads,
    the queue with availability and fit hints (``fit.py``) against the reference load,
    what was played and declined, the guests. The DJ token is kept in ``kv``. The CSV
    export guards against formula injection (cells starting ``= + - @`` get a ``'``).

Every read of the requests comes from one snapshot, reloaded after a change (a version
counter); availability is cached for a few seconds. Guest views and the players' list
are built from those, so polling guests cost little.
"""

from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import hmac
import io
import logging
import math
import re
import secrets
import unicodedata
from collections import OrderedDict, deque
from collections.abc import Iterable, Sequence
from dataclasses import replace
from datetime import datetime
from typing import Any, Protocol

from hub.config import HubConfig, PartyConfig
from hub.core.clock import Clock
from hub.core.models import (
    HUB_PROVIDER,
    Capability,
    SearchPage,
    SearchQuery,
    Track,
)
from hub.core.musickeys import parse_key
from hub.core.registry import CallResult
from hub.core.search import merge_results
from hub.core.text import join_artists, normalize_for_match, normalize_query, sanitize
from hub.party import fit as fitting
from hub.party.models import (
    Availability,
    DjGuest,
    DjGuestAction,
    DjLoad,
    DjRequest,
    DjRequestAction,
    DjSession,
    DjSessionAction,
    DjState,
    DjStats,
    DjSupporter,
    GuestMe,
    GuestRequest,
    GuestState,
    GuestTrack,
    PartyCore,
    PartyError,
    PlayerRow,
    QueueAnswer,
    RequestAnswer,
    SearchAnswer,
    TunnelStatus,
)
from hub.party.store import GuestRow, GuestSummary, PartyStore, RequestRow, SessionRow
from hub.storage.db import Database

CODE_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
CODE_LENGTH = 6
LIBRARY_PROVIDERS = frozenset({"local", "engine"})
LIBRARY_LABEL = "DJ's library"

MAX_NAME_CHARS = 24
MIN_QUERY_CHARS = 2
MAX_QUERY_CHARS = 80
MAX_NOTE_CHARS = 120  # the DJ's note when declining
MAX_ANNOUNCEMENT_CHARS = 140
MAX_TITLE_CHARS = 60
GUEST_MEMO_SIZE = 600  # per guest: the tracks their searches returned, they may request
GUEST_MEMOS = 2000  # guests whose search results are remembered (the least recent go)
AVAILABILITY_CACHE_MAX = 20_000
LOADS_KEPT = 10
NOW_PLAYING_S = 20 * 60  # QueueAnswer.now: a request played within this
PLAYED_SHOWN = 50
GUEST_QUEUE_SHOWN = 300  # a guest's queue view; positions count the whole queue
SHOWN_REQUESTERS = 3
PLAYER_NAMES = 2
PLAYER_COMMENT_CHARS = 80
SEEN_EVERY_S = 60.0
SEARCH_WINDOW_S = 60.0
AVAILABILITY_TTL_S = 3.0
# A request waits this long for party_acquire (it usually takes a few database reads);
# a slower one finishes in the background.
ACQUIRE_WAIT_S = 5.0
DJ_LIST_CAP = 300  # played and declined requests on the DJ page
DJ_GUESTS_CAP = 500

KV_NAMESPACE = "party"
KV_DJ_TOKEN = "dj_token"

# Registry calls get the search deadline as their budget; they answer "pending" at it.
# This is the extra wait before one that overran is given up.
_SEARCH_GRACE_S = 0.25
_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{16,128}")
_GUEST_ID_RE = re.compile(r"[0-9a-f]{64}")
_MAX_INPUT_CHARS = 4096  # longer names, messages or codes are refused before cleaning
_MAX_REF_CHARS = 512
_HANDLE_RE = re.compile(r"t[A-Za-z0-9_-]{20}")
# Fill characters that show as nothing although they are letters or symbols.
_BLANKS = frozenset("\u115f\u1160\u3164\uffa0\u2800")
_MAX_PEER_CHARS = 64
_MAX_TRACK_TEXT = 200
_MAX_ART_URL = 2048
_COMBINING_RUN = 2  # combining marks kept in a row ("Zalgo" text stacks dozens)
_ZWJ = "‍"  # joins emoji sequences; every other format character goes
_ISRC_JUNK_RE = re.compile(r"[^0-9A-Za-z]")
_ORIGINAL_MIX_SUFFIX = " original mix"
_ORIGINAL_MIXES = frozenset({"original mix", "original"})
# Spreadsheets run a cell starting with one of these as a formula.
_FORMULA_START = ("=", "+", "-", "@", "\t", "\r", "＝", "＋", "－", "＠")
# The statuses each DJ action applies to ("remove" applies to any).
_DJ_ACTION_FROM: dict[str, frozenset[str]] = {
    "decline": frozenset({"queued"}),
    "restore": frozenset({"declined", "withdrawn"}),
    "played": frozenset({"queued"}),
    "unplay": frozenset({"played"}),
    "pin": frozenset({"queued"}),
    "unpin": frozenset({"queued"}),
}
_SIMILAR_ORDER = {"queued": 0, "played": 1, "declined": 1}
_UNKNOWN = Availability(status="unknown")
_READY = Availability(status="ready")


class PartyRegistry(Protocol):
    """What the party needs from ``ProviderRegistry``."""

    def with_capability(self, capability: Capability, /) -> list[str]: ...

    async def search(
        self, provider_id: str, q: SearchQuery, /, *, budget_s: float | None
    ) -> CallResult[SearchPage]: ...

    def priority(self, provider_id: str, /) -> int: ...


# ---------------------------------------------------------------------------------------
# Text and track helpers
# ---------------------------------------------------------------------------------------


def clean_text(value: str) -> str:
    """Guest-written text made fit to show: ``sanitize`` (control characters, NFC,
    whitespace), without invisible format characters (a bidi override would reverse what
    the DJ reads; the zero-width joiner of emoji sequences stays), private-use and
    unassigned code points, and with at most two combining marks in a row."""
    text = sanitize(value)
    out: list[str] = []
    marks = 0
    for ch in text:
        category = unicodedata.category(ch)
        if (category == "Cf" and ch != _ZWJ) or category in ("Co", "Cn", "Cs"):
            continue
        if category in ("Mn", "Me"):
            marks += 1
            if marks > _COMBINING_RUN:
                continue
        else:
            marks = 0
        out.append(ch)
    return sanitize("".join(out))


def plain_text(value: str) -> str:
    """Text for the player's comment column: no emoji or other symbols, no combining
    marks or invisible characters (its font may lack them)."""
    kept = (
        ch
        for ch in clean_text(value)
        if ord(ch) <= 0xFFFF and unicodedata.category(ch) not in ("So", "Cf", "Mn", "Me")
    )
    return sanitize("".join(kept))


def _cap(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 1].rstrip() + "…"


def norm_isrc(isrc: str | None) -> str | None:
    if not isrc:
        return None
    return _ISRC_JUNK_RE.sub("", isrc).upper() or None


def match_key(track: Track) -> str | None:
    """``"first artist - title mix"`` folded (``normalize_for_match``: case, accents,
    punctuation, featuring credits), a mix named in the title or the mix field alike,
    "Original Mix" left out; None without an artist or title. Equal keys: the same
    song from different providers."""
    artist = normalize_for_match(track.artists[0]) if track.artists else ""
    title = normalize_for_match(track.title)
    mix = normalize_for_match(track.mix) if track.mix else ""
    if mix in _ORIGINAL_MIXES:
        mix = ""
    if mix and not title.endswith(mix):
        title = f"{title} {mix}"
    if title.endswith(_ORIGINAL_MIX_SUFFIX):
        title = title[: -len(_ORIGINAL_MIX_SUFFIX)].rstrip()
    if not artist or not title:
        return None
    return f"{artist} - {title}"


def _title(track: Track) -> str:
    title = sanitize(track.title, max_len=_MAX_TRACK_TEXT)
    mix = sanitize(track.mix, max_len=_MAX_TRACK_TEXT)
    if mix and mix.casefold() not in title.casefold():
        title = f"{title} ({mix})"
    return title or track.ref


def _artist(track: Track) -> str:
    return sanitize(join_artists(track.artists), max_len=_MAX_TRACK_TEXT)


def _bpm(track: Track | None) -> float | None:
    bpm = None if track is None else track.bpm
    if bpm is None or not math.isfinite(bpm) or bpm <= 0:
        return None
    return round(float(bpm), 1)


def _camelot(track: Track | None) -> str | None:
    if track is None:
        return None
    key = parse_key(track.key_camelot) or parse_key(track.key_text)
    return None if key is None else key.camelot


def _length(track: Track) -> int | None:
    ms = track.duration_ms
    return round(ms / 1000) if ms is not None and ms > 0 else None


def _art(track: Track) -> str | None:
    url = track.artwork.url if track.artwork is not None else None
    if not url or not url.startswith("https://") or len(url) > _MAX_ART_URL:
        return None
    if any(ch.isspace() or ch in "\"'<>\\" for ch in url):
        return None
    return url


def _explicit(track: Track) -> bool:
    return track.extras.get("explicit") is True


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def new_code() -> str:
    return "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))


def _formula_safe(value: object) -> str:
    text = "" if value is None else str(value)
    return f"'{text}" if text.startswith(_FORMULA_START) else text


def _local_time(ts: float | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------------------
# Queue helpers (pure, over a snapshot of the party's requests)
# ---------------------------------------------------------------------------------------


def queue_order(rows: Iterable[RequestRow]) -> list[RequestRow]:
    """Queued requests: pinned first, then by votes, then oldest first."""
    queued = [r for r in rows if r.status == "queued"]
    queued.sort(key=lambda r: (not r.pinned, -r.votes, r.created_at, r.id))
    return queued


def _played(rows: Iterable[RequestRow]) -> list[RequestRow]:
    played = [r for r in rows if r.status == "played"]
    played.sort(key=lambda r: (r.played_at or r.updated_at, r.id), reverse=True)
    return played


def _declined(rows: Iterable[RequestRow]) -> list[RequestRow]:
    declined = [r for r in rows if r.status == "declined"]
    declined.sort(key=lambda r: (r.updated_at, r.id), reverse=True)
    return declined


def _similar(
    rows: Iterable[RequestRow], isrc: str | None, key: str | None, statuses: Iterable[str]
) -> RequestRow | None:
    """A request of the same song by ISRC or match key with one of ``statuses``: queued
    first (in queue order), then the most recent."""
    wanted = set(statuses)
    hits = [
        r
        for r in rows
        if r.status in wanted
        and (
            (key is not None and r.match_key == key)
            # An ISRC alone also covers other edits of a recording: only when a side has
            # no match key.
            or (isrc is not None and r.isrc == isrc and (key is None or r.match_key is None))
        )
    ]
    if not hits:
        return None
    queued = queue_order(hits)
    if queued:
        return queued[0]
    return max(hits, key=lambda r: (r.played_at or r.updated_at, r.id))


def find_request(
    rows: Sequence[RequestRow], ref: str, isrc: str | None, key: str | None
) -> RequestRow | None:
    """The request a track belongs to tonight: the one with its ref (unless withdrawn),
    else a queued one of the same song, else a played or declined one of it."""
    same = next((r for r in rows if r.track_ref == ref and r.status != "withdrawn"), None)
    if same is not None:
        return same
    return _similar(rows, isrc, key, ("queued", "played", "declined"))


def _open_count(rows: Iterable[RequestRow], guest_id: str) -> int:
    return sum(
        1
        for r in rows
        if r.status == "queued" and any(s.guest_id == guest_id for s in r.requesters)
    )


def player_comment(row: RequestRow, availability: Availability | None) -> str | None:
    """``"NEXT · 3 votes · Anna, Tom +1 · for Jan!"``: pinned, the audio when it is not
    ready, the votes (more than one), the first requesters, the first message."""
    parts: list[str] = []
    if row.pinned:
        parts.append("NEXT")
    status = availability.status if availability is not None else "unknown"
    if status == "fetching":
        parts.append("fetching")
    elif status == "failed":
        parts.append("not found")
    if row.votes > 1:
        parts.append(f"{row.votes} votes")
    requesters = tuple(s for s in row.requesters if not s.blocked)
    if requesters:
        names = ", ".join(plain_text(s.name) or "guest" for s in requesters[:PLAYER_NAMES])
        more = len(requesters) - PLAYER_NAMES
        parts.append(f"{names} +{more}" if more > 0 else names)
        message = plain_text(requesters[0].message or "")
        if message:
            parts.append(message)
    text = sanitize(" · ".join(parts))
    return _cap(text, PLAYER_COMMENT_CHARS) or None


# ---------------------------------------------------------------------------------------
# The service
# ---------------------------------------------------------------------------------------


class PartyService:
    """Implements ``PartyApi`` (for ``web.py``) and ``RequestsSource`` (for ``HubCore``)."""

    def __init__(
        self,
        *,
        config: HubConfig,
        db: Database,
        core: PartyCore,
        registry: PartyRegistry,
        clock: Clock,
        log: logging.Logger,
    ) -> None:
        self._config = config
        self._db = db
        self._core = core
        self._registry = registry
        self._clock = clock
        self._log = log
        self._store = PartyStore(db, clock)
        self._lock = asyncio.Lock()  # every change of parties, guests and requests
        self._current: SessionRow | None = None
        self._dj_token: str | None = None
        self._version = 0  # bumped by every change; the snapshot is tagged with it
        self._snapshot: tuple[int, int, list[RequestRow]] | None = None
        # guest id -> handle -> track: what each guest's searches returned
        self._memos: OrderedDict[str, OrderedDict[str, Track]] = OrderedDict()
        self._handle_key = secrets.token_bytes(32)
        self._searches: dict[str, deque[float]] = {}
        self._availability_cache: dict[str, tuple[float, Availability]] = {}
        self._loads: deque[DjLoad] = deque(maxlen=LOADS_KEPT)
        self._tunnel = TunnelStatus(mode=config.party.tunnel.mode, state="off")
        self._local_url: str | None = None
        self._lan_url: str | None = None
        self._tasks: set[asyncio.Task[Any]] = set()

    @property
    def _party(self) -> PartyConfig:
        return self._config.party

    @property
    def _session(self) -> SessionRow:
        if self._current is None:
            raise RuntimeError("PartyService is not started")
        return self._current

    # -- lifecycle -------------------------------------------------------------------------

    async def start(self) -> None:
        session = await self._store.current_session()
        if session is None:
            session = await self._store.start_session(self._party.title, new_code())
            self._log.info("party: new party %r", session.title)
        else:
            self._log.info("party: continuing the party %r", session.title)
        self._current = session
        self._dj_token = await self._load_dj_token()

    async def stop(self) -> None:
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    # -- guest -----------------------------------------------------------------------------

    async def state(self, token: str | None) -> GuestState:
        guest = await self._find_guest(token)
        return self._guest_state(guest, await self._rows())

    async def join(self, name: str, code: str | None) -> tuple[str, GuestState]:
        async with self._lock:
            self._check_code(code)
            clean = self._clean_name(name)
            token = secrets.token_urlsafe(24)
            guest = await self._store.add_guest(self._session.id, _token_hash(token), clean)
        self._log.info("party: %r joined", clean)
        return token, self._guest_state(guest, await self._rows())

    async def rename(self, token: str | None, name: str) -> GuestState:
        guest = await self._writer(token)
        clean = self._clean_name(name)
        async with self._lock:
            await self._store.rename_guest(guest.id, clean)
            # Names are in the players' comments: refresh them only when this one shows.
            shows = any(
                r.status == "queued" and any(s.guest_id == guest.id for s in r.requesters)
                for r in await self._rows()
            )
            self._bump(notify=shows and not guest.blocked)
        fresh = await self._store.guest(self._session.id, guest.id)
        return self._guest_state(fresh, await self._rows())

    async def search(self, token: str | None, text: str) -> SearchAnswer:
        guest = await self._joined(token)
        if not isinstance(text, str) or len(text) > _MAX_INPUT_CHARS:
            raise PartyError("bad_request", "Search with 2 to 80 characters.")
        clean = sanitize(text)
        normalized = normalize_query(clean)
        if not MIN_QUERY_CHARS <= len(clean) <= MAX_QUERY_CHARS or len(normalized) < 2:
            raise PartyError("bad_request", "Search with 2 to 80 characters.")
        self._take_search(guest.id)
        found, pending = await self._fan_out(clean, normalized)
        shown = await self._shown(found)
        pairs = [
            (original, display)
            for original, display in zip(found, shown, strict=True)
            if not (self._party.hide_explicit and (_explicit(original) or _explicit(display)))
        ]
        for original, _display in pairs:
            self._remember(guest.id, original)
        rows = await self._rows()
        availability = await self._availability([display for _o, display in pairs])
        tracks = [
            self._guest_track(original, display, rows, availability.get(original.ref))
            for original, display in pairs
        ]
        return SearchAnswer(query=clean, tracks=tracks, pending=pending)

    async def request(self, token: str | None, ref: str, message: str | None) -> RequestAnswer:
        guest = await self._joined(token)
        self._check_writer(guest)
        if self._session.paused:
            raise PartyError("paused", "Requests are paused.")
        note = self._clean_message(message)
        track = self._requestable(guest.id, ref)
        shown = (await self._shown([track]))[0]
        isrc, key = norm_isrc(track.isrc), match_key(track)
        acquire = False
        async with self._lock:
            # Checked again under the lock: a new party, a block or a pause may have come
            # while the track was looked up.
            guest = await self._joined(token)
            self._check_writer(guest)
            if self._session.paused:
                raise PartyError("paused", "Requests are paused.")
            rows = await self._rows()
            same = next((r for r in rows if r.track_ref == track.ref), None)
            target = find_request(rows, track.ref, isrc, key)
            if target is not None:
                if target.status == "played":
                    raise PartyError("already_played", "That one was played tonight already.")
                if target.status == "declined":
                    raise PartyError("declined", "The DJ passed on that one tonight.")
                request_id = target.id
                support = target.support_of(guest.id)
                if support is None:
                    self._check_limits(guest, rows)
                    await self._store.add_supporter(target.id, guest.id, "request", note)
                    self._bump(notify=True)
                first = target.requesters[0].guest_id if target.requesters else None
                merged = first != guest.id
            elif same is not None:  # withdrawn: asked for again
                self._check_limits(guest, rows)
                await self._store.requeue(same.id, shown, guest_id=guest.id, message=note)
                self._bump(notify=False)
                request_id, merged, acquire = same.id, False, True
            else:
                self._check_limits(guest, rows)
                request_id = await self._store.add_request(
                    self._session.id,
                    shown,
                    isrc=isrc,
                    match_key=key,
                    guest_id=guest.id,
                    message=note,
                )
                self._bump(notify=False)
                merged, acquire = False, True
        if acquire:
            self._log.info("party: %r requested %s", guest.name, track.ref)
            await self._acquire(track)
        rows = await self._rows()
        fresh = await self._store.guest(self._session.id, guest.id) or guest
        row = _by_id(rows, request_id)
        view = (await self._guest_views([row], fresh.id, rows))[0]
        return RequestAnswer(request=view, merged=merged, state=self._guest_state(fresh, rows))

    async def vote(self, token: str | None, request_id: int, on: bool) -> GuestRequest:
        guest = await self._writer(token)
        on = on is True  # only a real true adds a vote
        async with self._lock:
            row = self._votable(await self._rows(), request_id)
            support = row.support_of(guest.id)
            if on and support is None:
                await self._store.add_supporter(row.id, guest.id, "vote")
                self._bump(notify=True)
            elif not on and support is not None and support.kind == "vote":
                await self._store.remove_vote(row.id, guest.id)
                self._bump(notify=True)
        rows = await self._rows()
        row = _by_id(rows, request_id)
        return (await self._guest_views([row], guest.id, rows))[0]

    async def withdraw(self, token: str | None, request_id: int) -> None:
        guest = await self._writer(token)
        async with self._lock:
            row = self._votable(await self._rows(), request_id)
            support = row.support_of(guest.id)
            if support is None or support.kind != "request":
                raise PartyError("forbidden", "Only your own requests can be withdrawn.")
            await self._store.withdraw(row.id, guest.id)
            self._bump(notify=True)

    async def queue(self, token: str | None) -> QueueAnswer:
        guest = await self._joined(token)
        rows = await self._rows()
        queue = queue_order(rows)
        played = _played(rows)
        mine = [
            r
            for r in rows
            if r.status != "withdrawn" and any(s.guest_id == guest.id for s in r.requesters)
        ]
        mine.sort(key=lambda r: (_support_time(r, guest.id), r.id), reverse=True)
        cutoff = self._clock.time() - NOW_PLAYING_S
        now_row = next((r for r in played if (r.played_at or 0.0) >= cutoff), None)
        positions = {r.id: i for i, r in enumerate(queue, start=1)}
        shown_queue = queue[:GUEST_QUEUE_SHOWN]
        shown_played = played[:PLAYED_SHOWN]
        everything = [*shown_queue, *shown_played, *mine, *([now_row] if now_row else [])]
        views = await self._guest_views(everything, guest.id, rows, positions=positions)
        by_id = {v.id: v for v in views}
        return QueueAnswer(
            state=self._guest_state(guest, rows),
            queue=[by_id[r.id] for r in shown_queue],
            played=[by_id[r.id] for r in shown_played],
            mine=[by_id[r.id] for r in mine],
            now=by_id[now_row.id] if now_row is not None else None,
        )

    # -- RequestsSource --------------------------------------------------------------------

    async def player_list(self) -> list[PlayerRow]:
        queue = queue_order(await self._rows())
        # Uncached: the players show this list until it changes again.
        availability = await self._availability([r.track for r in queue], fresh=True)
        return [
            PlayerRow(ref=r.track_ref, comment=player_comment(r, availability.get(r.track_ref)))
            for r in queue
        ]

    async def player_count(self) -> int:
        return sum(1 for r in await self._rows() if r.status == "queued")

    async def on_loaded(self, ref: str, peer: str | None) -> None:
        try:
            await self._on_loaded(ref, peer)
        except Exception:
            self._log.warning("party: noting the load of %r failed", ref, exc_info=True)

    async def _on_loaded(self, ref: str, peer: str | None) -> None:
        track = await self._lookup(ref)
        shown = (await self._shown([track]))[0] if track is not None else None
        isrc = norm_isrc(track.isrc) if track is not None else None
        key = match_key(track) if track is not None else None
        async with self._lock:
            rows = await self._rows()
            target = next((r for r in rows if r.track_ref == ref and r.status == "queued"), None)
            target = target or _similar(rows, isrc, key, ("queued",))
            if target is not None and self._party.mark_played_on_load:
                await self._store.mark_played(target.id)
                self._bump(notify=True)
                self._log.info("party: request %s played (%s loaded)", target.track_ref, ref)
            if target is None:  # loaded again after it was played: still that request
                found = find_request(rows, ref, isrc, key)
                target = found if found is not None and found.status == "played" else None
                if target is not None:  # playing again: it is the one playing now
                    await self._store.mark_played(target.id)
                    self._bump(notify=False)
            if target is None and track is not None and shown is not None:
                target = await self._dj_pick(rows, ref, shown, isrc, key)
            request_id = target.id if target is not None else None
        self._loads.appendleft(
            DjLoad(
                ref=ref,
                title=_title(shown) if shown is not None else ref,
                artist=_artist(shown) if shown is not None else "",
                bpm=_bpm(shown),
                key=_camelot(shown),
                peer=sanitize(peer, max_len=_MAX_PEER_CHARS) or None,
                at=self._clock.time(),
                request_id=request_id,
            )
        )

    async def _dj_pick(
        self,
        rows: Sequence[RequestRow],
        ref: str,
        shown: Track,
        isrc: str | None,
        key: str | None,
    ) -> RequestRow | None:
        """A load nobody asked for joins the played list (``show_dj_picks``). Under the
        lock."""
        if not self._party.show_dj_picks or shown.provider == HUB_PROVIDER:
            return None
        same = next((r for r in rows if r.track_ref == ref), None)
        if same is not None:  # declined or withdrawn earlier: played after all
            await self._store.mark_played(same.id)
        else:
            await self._store.add_played(self._session.id, shown, isrc=isrc, match_key=key)
        self._bump(notify=False)
        return next((r for r in await self._rows() if r.track_ref == ref), None)

    # -- DJ --------------------------------------------------------------------------------

    async def dj_token(self) -> str:
        if self._dj_token is None:
            self._dj_token = await self._load_dj_token()
        return self._dj_token

    async def dj_state(self, reference: str | None = None) -> DjState:
        session = self._session
        rows = await self._rows()
        queue = queue_order(rows)
        played = _played(rows)[:DJ_LIST_CAP]
        declined = _declined(rows)[:DJ_LIST_CAP]
        listed = [*queue, *played, *declined]
        shown = await self._shown_by_id(listed)
        availability = await self._availability([shown[r.id] for r in listed])
        ref_load = self._reference(reference)
        positions = {r.id: i for i, r in enumerate(queue, start=1)}

        def view(row: RequestRow) -> DjRequest:
            return self._dj_view(
                row,
                shown[row.id],
                availability.get(row.track_ref),
                position=positions.get(row.id),
                reference=ref_load,
            )

        guests = await self._store.guests(session.id, limit=DJ_GUESTS_CAP)
        live = [r for r in rows if r.status != "withdrawn" and r.supporters]
        stats = DjStats(
            guests=await self._store.guest_count(session.id),
            requests=len(live),
            queued=len(queue),
            played=sum(1 for r in rows if r.status == "played"),
            declined=sum(1 for r in rows if r.status == "declined"),
            votes=sum(1 for r in live for s in r.supporters if s.kind == "vote"),
        )
        return DjState(
            session=DjSession(
                id=session.id,
                title=session.title,
                code=session.code,
                started_at=session.started_at,
                paused=session.paused,
                announcement=session.announcement,
            ),
            guest_url=self._guest_url(),
            local_guest_url=self._link(
                self._local_url or f"http://127.0.0.1:{self._party.guest_port}"
            ),
            lan_guest_url=self._link(self._lan_url) if self._lan_url else None,
            tunnel=self._tunnel,
            reference=ref_load,
            loads=list(self._loads),
            queue=[view(r) for r in queue],
            played=[view(r) for r in played],
            declined=[view(r) for r in declined],
            guests=[_dj_guest(g) for g in guests],
            stats=stats,
        )

    async def dj_request(
        self, request_id: int, action: DjRequestAction, note: str | None = None
    ) -> DjRequest:
        removed: RequestRow | None = None
        async with self._lock:
            row = await self._store.request(self._session.id, request_id)
            if row is None:
                raise PartyError("not_found", "That request is gone.")
            allowed = _DJ_ACTION_FROM.get(action)
            if allowed is not None and row.status not in allowed:
                raise PartyError("conflict", f"A {row.status} request cannot be {action}ed.")
            if action == "decline":
                text = sanitize(note, max_len=MAX_NOTE_CHARS) if isinstance(note, str) else ""
                await self._store.decline(row.id, text or None)
            elif action == "remove" or (action == "unplay" and not row.supporters):
                # (Unplaying a DJ's pick removes it: there is nobody to queue it for.)
                await self._store.remove(row.id)
                self._bump(notify=True)
                removed = row
            elif action in ("restore", "unplay"):
                await self._store.requeue_as_is(row.id)
            elif action == "played":
                await self._store.mark_played(row.id)
            elif action in ("pin", "unpin"):
                await self._store.set_pinned(row.id, action == "pin")
            else:
                raise PartyError("bad_request", f"Unknown action {action!r}.")
            if removed is None:
                self._bump(notify=True)
        if removed is not None:  # gone: its last view
            return self._dj_view(removed, removed.track, None, position=None, reference=None)
        rows = await self._rows()
        row = _by_id(rows, request_id)
        shown = (await self._shown([row.track]))[0]
        availability = await self._availability([shown])
        positions = {r.id: i for i, r in enumerate(queue_order(rows), start=1)}
        return self._dj_view(
            row,
            shown,
            availability.get(row.track_ref),
            position=positions.get(row.id),
            reference=self._reference(None),
        )

    async def dj_guest(self, guest_id: str, action: DjGuestAction) -> DjGuest:
        if not isinstance(guest_id, str) or not _GUEST_ID_RE.fullmatch(guest_id):
            raise PartyError("not_found", "No such guest.")
        async with self._lock:
            guest = await self._store.guest(self._session.id, guest_id)
            if guest is None:
                raise PartyError("not_found", "No such guest.")
            if action not in ("block", "unblock"):
                raise PartyError("bad_request", f"Unknown action {action!r}.")
            await self._store.set_blocked(guest.id, action == "block")
            self._bump(notify=False)
            summary = await self._store.guest_summary(self._session.id, guest.id)
        if summary is None:
            raise PartyError("not_found", "No such guest.")
        self._log.info("party: %s %r", "blocked" if action == "block" else "unblocked", guest.name)
        return _dj_guest(summary)

    async def dj_session(self, action: DjSessionAction, text: str | None = None) -> DjState:
        clean = sanitize(text) if isinstance(text, str) else ""
        async with self._lock:
            session = self._session
            if action in ("pause", "resume"):
                paused = action == "pause"
                await self._store.set_paused(session.id, paused)
                self._current = replace(session, paused=paused)
            elif action == "announce":
                announcement = _cap(clean, MAX_ANNOUNCEMENT_CHARS) or None
                await self._store.set_announcement(session.id, announcement)
                self._current = replace(session, announcement=announcement)
            elif action == "rename":
                if not clean:
                    raise PartyError("bad_request", "The party needs a title.")
                title = clean[:MAX_TITLE_CHARS].rstrip()
                await self._store.set_title(session.id, title)
                self._current = replace(session, title=title)
            elif action == "new":
                title = clean[:MAX_TITLE_CHARS].rstrip() or self._party.title
                code = new_code()
                while code == session.code:
                    code = new_code()
                self._current = await self._store.start_session(title, code)
                self._searches.clear()
                self._log.info("party: new party %r", title)
            else:
                raise PartyError("bad_request", f"Unknown action {action!r}.")
            self._bump(notify=action == "new")
        return await self.dj_state()

    async def dj_export_csv(self) -> str:
        rows = [r for r in await self._rows() if r.status != "withdrawn"]
        rows.sort(key=lambda r: (r.created_at, r.id))
        shown = await self._shown_by_id(rows)
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(
            ["time", "status", "artist", "title", "bpm", "key", "votes", "requesters", "messages"]
        )
        for row in rows:
            track = shown[row.id]
            bpm = _bpm(track)
            requesters = row.requesters
            messages = [f"{s.name}: {s.message}" for s in requesters if s.message]
            cells: list[object] = [
                _local_time(row.created_at),
                row.status,
                _artist(track),
                _title(track),
                "" if bpm is None else f"{bpm:g}",
                _camelot(track) or "",
                row.votes,
                ", ".join(s.name for s in requesters) if row.supporters else "DJ's pick",
                " | ".join(messages),
            ]
            writer.writerow([_formula_safe(c) for c in cells])
        return out.getvalue()

    async def guest_link(self) -> str | None:
        return self._guest_url()

    # -- wiring ----------------------------------------------------------------------------

    def set_tunnel(self, status: TunnelStatus) -> None:
        self._tunnel = status

    def set_local_urls(self, local: str, lan: str | None) -> None:
        self._local_url = local
        self._lan_url = lan

    # -- guests: identity and checks -------------------------------------------------------

    async def _find_guest(self, token: str | None) -> GuestRow | None:
        if not isinstance(token, str) or not _TOKEN_RE.fullmatch(token):
            return None
        guest = await self._store.guest(self._session.id, _token_hash(token))
        if guest is not None and self._clock.time() - guest.last_seen_at >= SEEN_EVERY_S:
            try:
                await self._store.touch_guest(guest.id)
            except Exception:
                self._log.debug("party: last-seen update failed", exc_info=True)
        return guest

    async def _joined(self, token: str | None) -> GuestRow:
        guest = await self._find_guest(token)
        if guest is None:
            raise PartyError("not_joined", "Join the party first.")
        return guest

    async def _writer(self, token: str | None) -> GuestRow:
        guest = await self._joined(token)
        self._check_writer(guest)
        return guest

    def _check_writer(self, guest: GuestRow) -> None:
        if guest.blocked:
            raise PartyError("blocked", "The DJ has blocked you from requesting.")

    def _check_code(self, code: str | None) -> None:
        if not self._party.require_code:
            return
        given = code.strip().upper() if isinstance(code, str) else ""
        if len(given) > _MAX_INPUT_CHARS:
            given = ""
        # compare_digest wants bytes for anything but ASCII strings.
        if not given or not hmac.compare_digest(
            given.encode("utf-8", "replace"), self._session.code.encode("ascii")
        ):
            raise PartyError("bad_code", "Scan the QR code at the party.")

    def _clean_name(self, name: object) -> str:
        if not isinstance(name, str) or len(name) > _MAX_INPUT_CHARS:
            raise PartyError("bad_name", f"Your name needs 1 to {MAX_NAME_CHARS} characters.")
        clean = clean_text(name)
        if not 1 <= len(clean) <= MAX_NAME_CHARS or not _visible(clean):
            raise PartyError("bad_name", f"Your name needs 1 to {MAX_NAME_CHARS} characters.")
        if self._blocked_word(clean):
            raise PartyError("bad_name", "Please pick another name.")
        return clean

    def _clean_message(self, message: object) -> str | None:
        if message is None:
            return None
        limit = self._party.max_message_chars
        if not isinstance(message, str) or len(message) > _MAX_INPUT_CHARS:
            raise PartyError("bad_message", f"Messages have at most {limit} characters.")
        clean = clean_text(message)
        if not clean:
            return None
        if not self._party.allow_messages:
            raise PartyError("bad_message", "Messages are turned off.")
        if len(clean) > limit:
            raise PartyError("bad_message", f"Messages have at most {limit} characters.")
        if self._blocked_word(clean):
            raise PartyError("bad_message", "Please write another message.")
        return clean

    def _blocked_word(self, text: str) -> bool:
        folded = text.casefold()
        return any(word.casefold() in folded for word in self._party.blocked_words if word)

    def _check_limits(self, guest: GuestRow, rows: Sequence[RequestRow]) -> None:
        most = self._party.max_open_per_guest
        if _open_count(rows, guest.id) >= most:
            raise PartyError(
                "limit_open",
                f"You have {most} songs waiting: request again once one is played.",
            )
        left = self._cooldown_left(guest)
        if left > 0:
            raise PartyError(
                "cooldown", f"Wait {left} s before your next request.", retry_after_s=left
            )

    def _cooldown_left(self, guest: GuestRow) -> int:
        if guest.last_request_at is None:
            return 0
        left = guest.last_request_at + self._party.cooldown_s - self._clock.time()
        return max(0, math.ceil(left - 1e-6))

    def _take_search(self, guest_id: str) -> None:
        """A sliding window of ``searches_per_minute`` per guest."""
        now = self._clock.monotonic()
        window = self._searches.get(guest_id)
        if window is None:
            if len(self._searches) > 10_000:
                self._prune_searches(now)
            window = self._searches[guest_id] = deque()
        while window and now - window[0] >= SEARCH_WINDOW_S:
            window.popleft()
        if len(window) >= self._party.searches_per_minute:
            retry = max(1, math.ceil(SEARCH_WINDOW_S - (now - window[0])))
            raise PartyError(
                "rate_limited", "Too many searches: wait a moment.", retry_after_s=retry
            )
        window.append(now)

    def _prune_searches(self, now: float) -> None:
        stale = [g for g, w in self._searches.items() if not w or now - w[-1] >= SEARCH_WINDOW_S]
        for guest_id in stale:
            del self._searches[guest_id]

    def _guest_state(self, guest: GuestRow | None, rows: Sequence[RequestRow]) -> GuestState:
        session = self._session
        party = self._party
        me = None
        if guest is not None:
            me = GuestMe(
                name=guest.name,
                open_requests=_open_count(rows, guest.id),
                max_open=party.max_open_per_guest,
                cooldown_left_s=self._cooldown_left(guest),
                blocked=guest.blocked,
            )
        return GuestState(
            title=session.title,
            session_id=session.id,
            paused=session.paused,
            announcement=session.announcement,
            code_required=party.require_code,
            allow_messages=party.allow_messages,
            max_message_chars=party.max_message_chars,
            me=me,
        )

    # -- requests: tracks ------------------------------------------------------------------

    def _handle(self, ref: str) -> str:
        """The guest pages' name for a track ref: opaque (a library ref holds a file
        path), stable for this run."""
        digest = hmac.new(self._handle_key, ref.encode("utf-8"), hashlib.sha256).digest()
        return "t" + base64.urlsafe_b64encode(digest[:15]).decode("ascii")

    def _requestable(self, guest_id: str, handle: object) -> Track:
        """The track a guest may request: one their searches returned."""
        unknown = PartyError("unknown_track", "That song is not in the results any more.")
        if not isinstance(handle, str) or not _HANDLE_RE.fullmatch(handle):
            raise unknown
        memo = self._memos.get(guest_id)
        track = memo.get(handle) if memo is not None else None
        if memo is None or track is None or track.provider == HUB_PROVIDER:
            raise unknown
        memo.move_to_end(handle)
        if self._party.hide_explicit and _explicit(track):
            raise unknown
        return track

    def _remember(self, guest_id: str, track: Track) -> None:
        memo = self._memos.get(guest_id)
        if memo is None:
            memo = self._memos[guest_id] = OrderedDict()
            while len(self._memos) > GUEST_MEMOS:
                self._memos.popitem(last=False)
        else:
            self._memos.move_to_end(guest_id)
        handle = self._handle(track.ref)
        memo[handle] = track
        memo.move_to_end(handle)
        while len(memo) > GUEST_MEMO_SIZE:
            memo.popitem(last=False)

    def _votable(self, rows: Sequence[RequestRow], request_id: int) -> RequestRow:
        row = next((r for r in rows if r.id == request_id), None)
        if row is None or row.status == "withdrawn":
            raise PartyError("not_found", "That request is gone.")
        if row.status == "played":
            raise PartyError("already_played", "That one was played tonight already.")
        if row.status == "declined":
            raise PartyError("declined", "The DJ passed on that one tonight.")
        return row

    async def _acquire(self, track: Track) -> None:
        """``party_acquire`` then refresh the players' list; waits ``ACQUIRE_WAIT_S`` at
        most, after which it finishes in the background."""
        task = asyncio.get_running_loop().create_task(
            self._acquire_and_announce(track), name=f"party: acquire {track.ref}"
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        await asyncio.wait({task}, timeout=ACQUIRE_WAIT_S)

    async def _acquire_and_announce(self, track: Track) -> None:
        try:
            availability = await self._core.party_acquire(track)
        except Exception:
            self._log.warning("party: getting %s failed", track.ref, exc_info=True)
        else:
            if isinstance(availability, Availability):
                self._availability_cache[track.ref] = (self._clock.monotonic(), availability)
        finally:
            self._notify()

    # -- search ----------------------------------------------------------------------------

    async def _fan_out(self, text: str, normalized: str) -> tuple[list[Track], bool]:
        """Merged results within the deadline, and whether a provider was still busy."""
        allowed = set(self._party.search_providers)
        pids = [
            pid
            for pid in self._registry.with_capability(Capability.SEARCH)
            if pid != HUB_PROVIDER and (not allowed or pid in allowed)
        ]
        if not pids:
            return [], False
        cfg = self._config.search
        # [search] max_results like the players' searches: the registry caches per limit,
        # so the guests and the players share cached pages.
        limit = max(1, cfg.max_results)
        query = SearchQuery(text=text, normalized=normalized, limit=limit, filters=[])
        budget = self._party.search_deadline_ms / 1000
        loop = asyncio.get_running_loop()
        tasks = {
            pid: loop.create_task(
                self._registry.search(pid, query, budget_s=budget), name=f"party search: {pid}"
            )
            for pid in pids
        }
        try:
            await asyncio.wait(tasks.values(), timeout=budget + _SEARCH_GRACE_S)
        except asyncio.CancelledError:
            for task in tasks.values():
                self._abandon(task)
            raise
        values: dict[str, list[Track]] = {}
        pending = False
        for pid, task in tasks.items():
            if not task.done():
                self._abandon(task)
                pending = True
                continue
            error = asyncio.CancelledError() if task.cancelled() else task.exception()
            if error is not None:
                # registry.search never raises; a bug, but only this provider's.
                self._log.warning("party: searching %r failed", pid, exc_info=error)
                continue
            result = task.result()
            if result.state == "pending":
                pending = True
            if result.has_value and result.value is not None:
                values[pid] = list(result.value.tracks[:limit])
        explicit = {t.ref for tracks in values.values() for t in tracks if _explicit(t)}
        merged = merge_results(
            values,
            priority=self._registry.priority,
            limit=sum(len(tracks) for tracks in values.values()),
            duration_tolerance_ms=cfg.dedupe_duration_tolerance_ms,
            query=normalized,
            max_per_provider=max(0, cfg.max_per_provider),
            cross_provider=True,
        )
        if self._party.hide_explicit and explicit:
            # A merged result also stands for its duplicates: any explicit one hides it.
            merged = [
                t
                for t in merged
                if t.ref not in explicit and not explicit.intersection(_also_on(t))
            ]
        return merged[: self._party.max_results], pending

    def _abandon(self, task: asyncio.Task[Any]) -> None:
        """Cancel a call nobody waits for; keep it referenced until it ends."""
        task.cancel()
        if task.done():
            return
        self._tasks.add(task)
        task.add_done_callback(self._forget)

    def _forget(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if not task.cancelled():
            task.exception()  # retrieved: nobody else will

    # -- views -----------------------------------------------------------------------------

    def _source(self, provider: str) -> str:
        if provider in LIBRARY_PROVIDERS:
            return LIBRARY_LABEL
        try:
            return sanitize(self._core.provider_title(provider), max_len=40) or provider
        except Exception:
            return provider

    def _guest_track(
        self,
        original: Track,
        display: Track,
        rows: Sequence[RequestRow],
        availability: Availability | None,
    ) -> GuestTrack:
        found = find_request(rows, original.ref, norm_isrc(original.isrc), match_key(original))
        return GuestTrack(
            ref=self._handle(original.ref),
            title=_title(display),
            artist=_artist(display),
            bpm=_bpm(display),
            key=_camelot(display),
            length_s=_length(display),
            art=_art(display),
            source=self._source(original.provider),
            ready=original.playable
            or (availability is not None and availability.status == "ready"),
            explicit=_explicit(original) or _explicit(display),
            request_id=found.id if found is not None else None,
            request_status=found.status if found is not None else None,
            votes=found.votes if found is not None else 0,
        )

    async def _guest_views(
        self,
        rows: Sequence[RequestRow],
        guest_id: str,
        everything: Sequence[RequestRow],
        *,
        positions: dict[int, int] | None = None,
    ) -> list[GuestRequest]:
        if positions is None:
            positions = {r.id: i for i, r in enumerate(queue_order(everything), start=1)}
        availability = await self._availability([r.track for r in rows])
        party = self._party
        views: list[GuestRequest] = []
        for row in rows:
            track = row.track
            support = row.support_of(guest_id)
            mine = support is not None and support.kind == "request"
            requesters = tuple(s for s in row.requesters if not s.blocked)
            names = [s.name for s in requesters[:SHOWN_REQUESTERS]] if party.show_requesters else []
            more = len(requesters) - len(names) if party.show_requesters else 0
            message = support.message if mine and support is not None else None
            if not message and party.show_messages and requesters:
                message = requesters[0].message
            found = availability.get(row.track_ref)
            views.append(
                GuestRequest(
                    id=row.id,
                    ref=self._handle(row.track_ref),
                    title=_title(track),
                    artist=_artist(track),
                    bpm=_bpm(track),
                    key=_camelot(track),
                    length_s=_length(track),
                    art=_art(track),
                    source=self._source(track.provider),
                    status=row.status,
                    ready=track.playable or (found is not None and found.status == "ready"),
                    votes=row.votes,
                    position=positions.get(row.id) if row.status == "queued" else None,
                    requested_by=names,
                    more_requesters=max(0, more),
                    message=message or None,
                    mine=mine,
                    voted=support is not None,
                    dj_note=row.dj_note if mine else None,
                    dj_pick=not row.supporters,
                    pinned=row.pinned,
                    created_at=row.created_at,
                    played_at=row.played_at,
                )
            )
        return views

    def _dj_view(
        self,
        row: RequestRow,
        shown: Track,
        availability: Availability | None,
        *,
        position: int | None,
        reference: DjLoad | None,
    ) -> DjRequest:
        bpm, key = _bpm(shown), _camelot(shown)
        found = availability if availability is not None else _UNKNOWN
        if shown.playable and found.status != "ready":
            found = _READY
        return DjRequest(
            id=row.id,
            ref=row.track_ref,
            title=_title(shown),
            artist=_artist(shown),
            bpm=bpm,
            key=key,
            length_s=_length(shown),
            art=_art(shown),
            source=self._source(row.track.provider),
            status=row.status,
            availability=found.status,
            availability_note=found.note,
            votes=row.votes,
            position=position if row.status == "queued" else None,
            pinned=row.pinned,
            supporters=[
                DjSupporter(
                    guest_id=s.guest_id,
                    name=s.name,
                    kind=s.kind,
                    message=s.message,
                    at=s.created_at,
                )
                for s in row.supporters
            ],
            fit=(
                fitting.fit(reference.bpm, reference.key, bpm, key)
                if reference is not None and row.status == "queued"
                else None
            ),
            dj_note=row.dj_note,
            dj_pick=not row.supporters,
            created_at=row.created_at,
            played_at=row.played_at,
        )

    def _reference(self, ref: str | None) -> DjLoad | None:
        if ref:
            picked = next((load for load in self._loads if load.ref == ref), None)
            if picked is not None:
                return picked
        return next(
            (load for load in self._loads if load.bpm is not None or load.key is not None), None
        )

    def _link(self, base: str) -> str:
        base = base.rstrip("/")
        if self._party.require_code:
            return f"{base}/?k={self._session.code}"
        return f"{base}/"

    def _guest_url(self) -> str | None:
        tunnel = self._tunnel
        if tunnel.mode != "off" and tunnel.url:
            return self._link(tunnel.url)
        if tunnel.mode == "off" and self._lan_url:
            return self._link(self._lan_url)
        return None

    # -- data ------------------------------------------------------------------------------

    async def _rows(self) -> list[RequestRow]:
        """Every request of the current party; reloaded after a change. Never mutate."""
        version, session_id = self._version, self._session.id
        cached = self._snapshot
        if cached is not None and cached[0] == version and cached[1] == session_id:
            return cached[2]
        rows = await self._store.requests(session_id)
        # Tagged with the version from before the read: a change committed meanwhile
        # makes the next call read again.
        self._snapshot = (version, session_id, rows)
        return rows

    def _bump(self, *, notify: bool) -> None:
        self._version += 1
        if notify:
            self._notify()

    def _notify(self) -> None:
        try:
            self._core.party_changed()
        except Exception:
            self._log.warning("party: refreshing the Requests list failed", exc_info=True)

    async def _lookup(self, ref: str) -> Track | None:
        try:
            return await self._core.party_lookup(ref)
        except Exception:
            self._log.warning("party: looking up %r failed", ref, exc_info=True)
            return None

    async def _shown(self, tracks: Sequence[Track]) -> list[Track]:
        """``tracks`` with the BPM and key the players show; the tracks themselves when
        the core cannot tell."""
        if not tracks:
            return []
        try:
            shown = list(await self._core.party_shown(tracks))
        except Exception:
            self._log.warning("party: BPM and key lookup failed", exc_info=True)
            return list(tracks)
        if len(shown) != len(tracks) or not all(isinstance(t, Track) for t in shown):
            return list(tracks)
        return shown

    async def _shown_by_id(self, rows: Sequence[RequestRow]) -> dict[int, Track]:
        shown = await self._shown([r.track for r in rows])
        return {row.id: track for row, track in zip(rows, shown, strict=True)}

    async def _availability(
        self, tracks: Sequence[Track], *, fresh: bool = False
    ) -> dict[str, Availability]:
        """By ref; cached for ``AVAILABILITY_TTL_S`` (guests poll) unless ``fresh``."""
        now = self._clock.monotonic()
        out: dict[str, Availability] = {}
        missing: dict[str, Track] = {}
        for track in tracks:
            if track.playable:
                out[track.ref] = _READY
                continue
            hit = self._availability_cache.get(track.ref)
            if not fresh and hit is not None and now - hit[0] < AVAILABILITY_TTL_S:
                out[track.ref] = hit[1]
            else:
                missing.setdefault(track.ref, track)
        if missing:
            try:
                got = await self._core.party_availability(list(missing.values()))
            except Exception:
                self._log.warning("party: availability lookup failed", exc_info=True)
                got = {}
            if len(self._availability_cache) > AVAILABILITY_CACHE_MAX:
                self._availability_cache = {
                    ref: hit
                    for ref, hit in self._availability_cache.items()
                    if now - hit[0] < AVAILABILITY_TTL_S
                }
            for ref in missing:
                found = got.get(ref)
                value = found if isinstance(found, Availability) else _UNKNOWN
                self._availability_cache[ref] = (now, value)
                out[ref] = value
        return out

    async def _load_dj_token(self) -> str:
        value = await self._db.kv_get(KV_NAMESPACE, KV_DJ_TOKEN)
        if isinstance(value, str) and len(value) >= 32 and _TOKEN_RE.fullmatch(value):
            return value
        token = secrets.token_urlsafe(24)
        await self._db.kv_set(KV_NAMESPACE, KV_DJ_TOKEN, token)
        return token


def _visible(text: str) -> bool:
    """Whether ``text`` shows something: a letter, digit, mark of punctuation or symbol
    that is not a blank filler."""
    return any(unicodedata.category(ch)[0] in "LNPS" and ch not in _BLANKS for ch in text)


def _also_on(track: Track) -> list[str]:
    value = track.extras.get("also_on")
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _by_id(rows: Iterable[RequestRow], request_id: int) -> RequestRow:
    row = next((r for r in rows if r.id == request_id), None)
    if row is None:  # a new party started meanwhile
        raise PartyError("not_found", "That request is gone.")
    return row


def _support_time(row: RequestRow, guest_id: str) -> float:
    support = row.support_of(guest_id)
    return support.created_at if support is not None else row.created_at


def _dj_guest(summary: GuestSummary) -> DjGuest:
    guest = summary.guest
    return DjGuest(
        id=guest.id,
        name=guest.name,
        requests=summary.requests,
        votes=summary.votes,
        blocked=guest.blocked,
        created_at=guest.created_at,
        last_seen_at=guest.last_seen_at,
    )
