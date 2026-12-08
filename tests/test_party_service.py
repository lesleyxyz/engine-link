"""Party mode's rules (hub/party/service.py) over a real database, with a fake core and
a fake registry: joining, searching, requesting, voting, the queue, the players' list,
loads and the DJ's export."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig, PartyConfig
from hub.core.models import ArtworkRef, Capability, SearchPage, SearchQuery, Track
from hub.core.registry import CallResult
from hub.party.models import (
    Availability,
    PartyApi,
    PartyError,
    RequestsSource,
    TunnelStatus,
)
from hub.party.service import PartyService
from hub.storage.db import Database
from tests.fakes import FakeClock, sample_track

LOG = logging.getLogger("test.party")


class FakeCore:
    """``PartyCore``: a catalog dict, BPMs the players show, availability by ref."""

    def __init__(self) -> None:
        self.catalog: dict[str, Track] = {}
        self.bpm: dict[str, float] = {}
        self.availability: dict[str, Availability] = {}
        self.acquired: list[str] = []
        self.changed = 0
        self.fail_lookup = False

    async def party_shown(self, tracks: Sequence[Track]) -> list[Track]:
        return [
            t.model_copy(update={"bpm": self.bpm[t.ref]}) if t.ref in self.bpm else t
            for t in tracks
        ]

    async def party_acquire(self, track: Track) -> Availability:
        self.acquired.append(track.ref)
        return self.availability.get(track.ref, Availability(status="fetching"))

    async def party_availability(self, tracks: Sequence[Track]) -> dict[str, Availability]:
        return {t.ref: self._status(t.ref) for t in tracks}

    def _status(self, ref: str) -> Availability:
        # What was acquired is fetching until told otherwise.
        fallback = "fetching" if ref in self.acquired else "unknown"
        return self.availability.get(ref, Availability(status=fallback))

    async def party_lookup(self, ref: str) -> Track | None:
        if self.fail_lookup:
            raise RuntimeError("catalog down")
        return self.catalog.get(ref)

    def party_changed(self) -> None:
        self.changed += 1

    def provider_title(self, provider_id: str) -> str:
        return provider_id.title()


class FakeRegistry:
    """Every provider answers at once from ``results``; those in ``pending`` ran out of
    budget."""

    def __init__(self, results: dict[str, list[Track]], pending: Sequence[str] = ()) -> None:
        self.results = results
        self.pending = set(pending)
        self.queries: list[tuple[str, SearchQuery]] = []

    def with_capability(self, capability: Capability) -> list[str]:
        assert capability is Capability.SEARCH
        return [*self.results, *self.pending]

    async def search(
        self, provider_id: str, q: SearchQuery, *, budget_s: float | None
    ) -> CallResult[SearchPage]:
        self.queries.append((provider_id, q))
        if provider_id in self.pending:
            return CallResult(provider_id, None, "pending")
        return CallResult(provider_id, SearchPage(tracks=self.results[provider_id]), "fetched")

    def priority(self, provider_id: str) -> int:
        return sorted(self.with_capability(Capability.SEARCH)).index(provider_id)


SONG = sample_track("beatport", "1", title="Shine On", artists=["Artist"], mix="Extended Mix")
OTHER = sample_track("beatport", "2", title="Other Song", artists=["Band"])
THIRD = sample_track("beatport", "3", title="Third", artists=["Trio"])
FOURTH = sample_track("beatport", "4", title="Fourth", artists=["Quartet"])
# The same song as SONG on another provider: mix in the title, no ISRC.
SONG_ELSEWHERE = sample_track(
    "spotify", "sp1", title="Shine On (Extended Mix)", artists=["Artist", "Guest"]
)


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
def core() -> FakeCore:
    return FakeCore()


@pytest.fixture
def registry() -> FakeRegistry:
    return FakeRegistry({"beatport": [SONG, OTHER, THIRD, FOURTH], "spotify": [SONG_ELSEWHERE]})


Make = Callable[..., Awaitable[PartyService]]


@pytest.fixture
async def make(
    db: Database, core: FakeCore, registry: FakeRegistry, clock: FakeClock
) -> AsyncIterator[Make]:
    started: list[PartyService] = []

    async def factory(**party: Any) -> PartyService:
        party.setdefault("cooldown_s", 0)
        config = HubConfig(party=PartyConfig(**party))
        service = PartyService(
            config=config, db=db, core=core, registry=registry, clock=clock, log=LOG
        )
        await service.start()
        started.append(service)
        return service

    yield factory
    for service in started:
        await service.stop()


async def joined(service: PartyService, name: str) -> str:
    state = await service.dj_state()
    token, _state = await service.join(name, state.session.code)
    return token


def H(service: PartyService, ref: str) -> str:
    """The guest pages' handle of ``ref``."""
    return service._handle(ref)


async def only_elsewhere(service: PartyService, registry: FakeRegistry, token: str) -> None:
    """A search by ``token`` that returns Spotify's copy of SONG unmerged."""
    beatport = registry.results.pop("beatport")
    try:
        await service.search(token, "shine")
    finally:
        registry.results["beatport"] = beatport


async def test_the_service_implements_both_interfaces(make: Make) -> None:
    service = await make()
    api: PartyApi = service
    source: RequestsSource = service
    assert api is source


async def test_join_checks_the_code_and_cleans_the_name(make: Make, db: Database) -> None:
    service = await make(blocked_words=["Badword"])
    code = (await service.dj_state()).session.code
    assert len(code) == 6 and code.isupper()
    for wrong in (None, "", "XXXXXX", code + "X"):
        with pytest.raises(PartyError) as err:
            await service.join("Anna", wrong)
        assert err.value.code == "bad_code"
    for bad in ("", "   ", "‮​", "x" * 25, "my BADWORD name", "ㅤ", "⠀́"):
        with pytest.raises(PartyError) as err:
            await service.join(bad, code)
        assert err.value.code == "bad_name"

    token, state = await service.join("  ‮An\x00na  ", code.lower())
    assert state.me is not None and state.me.name == "An na"
    # Only the token's SHA-256 is stored.
    rows = await db.fetchall("SELECT * FROM party_guests")
    assert [r["id"] for r in rows] == [hashlib.sha256(token.encode()).hexdigest()]
    assert all(token not in str(tuple(r)) for r in rows)

    assert (await service.state(token)).me is not None
    assert (await service.state(None)).me is None
    assert (await service.state("not-a-real-token-at-all")).me is None
    with pytest.raises(PartyError) as err:
        await service.queue("not-a-real-token-at-all")
    assert err.value.code == "not_joined"


async def test_a_new_party_makes_guests_join_again(make: Make) -> None:
    service = await make()
    old = (await service.dj_state()).session
    token = await joined(service, "Anna")
    await service.search(token, "shine")
    await service.request(token, H(service, SONG.ref), None)

    state = await service.dj_session("new", "Friday")
    assert state.session.title == "Friday" and state.session.code != old.code
    assert state.queue == [] and state.stats.guests == 0
    assert (await service.state(token)).me is None
    with pytest.raises(PartyError) as err:
        await service.search(token, "shine")
    assert err.value.code == "not_joined"
    with pytest.raises(PartyError) as err:
        await service.join("Anna", old.code)
    assert err.value.code == "bad_code"
    # A restart continues the current party.
    again = await make()
    assert (await again.dj_state()).session.id == state.session.id


async def test_search_labels_and_only_returned_tracks_can_be_requested(
    make: Make, core: FakeCore, registry: FakeRegistry
) -> None:
    local = sample_track(
        "local",
        "a",
        title="Mine",
        artists=["Me"],
        playable=True,
        artwork=ArtworkRef(provider="local", key="a", url="http://insecure/cover.jpg"),
    )
    registry.results["local"] = [local]
    registry.pending.add("youtube")
    core.bpm[OTHER.ref] = 126.04
    service = await make()
    token = await joined(service, "Anna")
    for bad in ("a", " a ", "x" * 81):
        with pytest.raises(PartyError) as err:
            await service.search(token, bad)
        assert err.value.code == "bad_request"

    answer = await service.search(token, "  Mine  ")
    assert answer.query == "Mine" and answer.pending  # youtube ran out of budget
    by_ref = {t.ref: t for t in answer.tracks}
    mine = by_ref[H(service, local.ref)]
    assert mine.source == "DJ's library" and mine.ready
    assert mine.art is None  # not https
    other = by_ref[H(service, OTHER.ref)]
    assert other.source == "Beatport" and other.bpm == 126.0
    # Merged across providers: Spotify's copy of SONG is not a row of its own.
    assert H(service, SONG_ELSEWHERE.ref) not in by_ref and H(service, SONG.ref) in by_ref
    assert by_ref[H(service, SONG.ref)].title == "Shine On (Extended Mix)"
    # Opaque: a library ref (a file path) never reaches the guests.
    assert all(":" not in t.ref for t in answer.tracks)
    assert {pid for pid, _q in registry.queries} == {"beatport", "spotify", "local", "youtube"}

    # Only what this guest's searches returned: not the catalog, not raw refs.
    core.catalog["youtube:v1"] = sample_track("youtube", "v1", title="From the catalog")
    ben = await joined(service, "Ben")
    for guest, ref in (
        (token, H(service, "youtube:v1")),
        (token, H(service, "hub:requests")),
        (token, OTHER.ref),
        (token, ""),
        (ben, H(service, OTHER.ref)),  # Anna's search, not Ben's
    ):
        with pytest.raises(PartyError) as err:
            await service.request(guest, ref, None)
        assert err.value.code == "unknown_track"
    answer2 = await service.request(token, H(service, OTHER.ref), None)
    assert answer2.request.ref == H(service, OTHER.ref)
    assert core.acquired == [OTHER.ref]


async def test_searches_are_rate_limited_per_guest(make: Make, clock: FakeClock) -> None:
    service = await make(searches_per_minute=2)
    anna, ben = await joined(service, "Anna"), await joined(service, "Ben")
    await service.search(anna, "shine")
    clock.advance(10)
    await service.search(anna, "shine")
    with pytest.raises(PartyError) as err:
        await service.search(anna, "shine")
    assert err.value.code == "rate_limited" and err.value.retry_after_s == 50
    await service.search(ben, "shine")  # per guest
    clock.advance(50)
    await service.search(anna, "shine")


async def test_the_same_song_merges_by_ref_and_by_match_key(
    make: Make, core: FakeCore, registry: FakeRegistry
) -> None:
    service = await make()
    anna, ben, cleo = [await joined(service, n) for n in ("Anna", "Ben", "Cleo")]
    await service.search(anna, "shine")
    await service.search(ben, "shine")
    await only_elsewhere(service, registry, cleo)

    first = await service.request(anna, H(service, SONG.ref), "for Jan!")
    assert not first.merged and first.request.mine and first.request.votes == 1
    second = await service.request(ben, H(service, SONG.ref), None)
    assert second.merged and second.request.votes == 2 and second.request.id == first.request.id
    # Another provider's copy: no ISRC, same folded artist, title and mix.
    third = await service.request(cleo, H(service, SONG_ELSEWHERE.ref), None)
    assert third.merged and third.request.id == first.request.id and third.request.votes == 3
    assert third.request.requested_by == ["Anna", "Ben", "Cleo"]
    # Asking again changes nothing.
    again = await service.request(anna, H(service, SONG.ref), "different")
    assert not again.merged and again.request.votes == 3 and again.request.message == "for Jan!"
    assert core.acquired == [SONG.ref]
    assert len(await service.player_list()) == 1 == await service.player_count()

    # Two guests asking for a new song at once: one request with two requesters.
    a, b = await asyncio.gather(
        service.request(anna, H(service, OTHER.ref), None),
        service.request(ben, H(service, OTHER.ref), None),
    )
    assert a.request.id == b.request.id and {a.merged, b.merged} == {True, False}
    assert (await service.dj_state()).stats.requests == 2


async def test_open_requests_and_cooldown_limit_a_guest(make: Make, clock: FakeClock) -> None:
    service = await make(max_open_per_guest=2, cooldown_s=30)
    anna, ben = await joined(service, "Anna"), await joined(service, "Ben")
    await service.search(anna, "song")
    await service.search(ben, "song")
    first = await service.request(anna, H(service, SONG.ref), None)
    assert first.state.me is not None and first.state.me.cooldown_left_s == 30
    with pytest.raises(PartyError) as err:
        await service.request(anna, H(service, OTHER.ref), None)
    assert err.value.code == "cooldown" and err.value.retry_after_s == 30
    clock.advance(31)
    await service.request(anna, H(service, OTHER.ref), None)
    clock.advance(31)
    with pytest.raises(PartyError) as err:
        await service.request(anna, H(service, THIRD.ref), None)
    assert err.value.code == "limit_open"
    # Joining someone else's request counts too; repeating one's own never does.
    await service.request(ben, H(service, THIRD.ref), None)
    with pytest.raises(PartyError) as err:
        await service.request(anna, H(service, THIRD.ref), None)
    assert err.value.code == "limit_open"
    assert not (await service.request(anna, H(service, SONG.ref), None)).merged

    await service.dj_request(first.request.id, "played")
    await service.request(anna, H(service, THIRD.ref), None)
    with pytest.raises(PartyError) as err:
        await service.request(anna, H(service, SONG.ref), None)
    assert err.value.code == "already_played"

    await service.dj_session("pause")
    with pytest.raises(PartyError) as err:
        await service.request(ben, H(service, FOURTH.ref), None)
    assert err.value.code == "paused"


async def test_votes_and_withdrawing(make: Make, core: FakeCore, registry: FakeRegistry) -> None:
    service = await make()
    anna, ben = await joined(service, "Anna"), await joined(service, "Ben")
    await service.search(anna, "song")
    await service.search(ben, "song")
    request = (await service.request(anna, H(service, SONG.ref), None)).request

    voted = await service.vote(ben, request.id, True)
    assert voted.votes == 2 and voted.voted and not voted.mine
    assert (await service.vote(ben, request.id, True)).votes == 2  # one vote per guest
    with pytest.raises(PartyError) as err:
        await service.withdraw(ben, request.id)
    assert err.value.code == "forbidden"
    assert (await service.vote(ben, request.id, False)).votes == 1
    assert (await service.vote(anna, request.id, False)).votes == 1  # a request stays

    changed = core.changed
    await service.withdraw(anna, request.id)
    assert core.changed > changed
    queue = await service.queue(anna)
    assert queue.queue == [] and queue.mine == []  # withdrawn: never shown
    with pytest.raises(PartyError) as err:
        await service.vote(ben, request.id, True)
    assert err.value.code == "not_found"
    # Asked for again: queued anew, acquired again.
    again = await service.request(ben, H(service, SONG.ref), None)
    assert again.request.id == request.id and again.request.status == "queued"
    assert core.acquired == [SONG.ref, SONG.ref]

    await service.dj_request(request.id, "decline", "not tonight, sorry " * 20)
    ben_queue = await service.queue(ben)
    assert ben_queue.mine[0].status == "declined"
    assert ben_queue.mine[0].dj_note is not None and len(ben_queue.mine[0].dj_note) <= 120
    with pytest.raises(PartyError) as err:
        await service.vote(anna, request.id, True)
    assert err.value.code == "declined"
    # The same song from another provider is declined too.
    await only_elsewhere(service, registry, anna)
    with pytest.raises(PartyError) as err:
        await service.request(anna, H(service, SONG_ELSEWHERE.ref), None)
    assert err.value.code == "declined"


async def test_last_unvote_withdraws_and_dj_actions_follow_the_status(make: Make) -> None:
    service = await make()
    anna, ben = await joined(service, "Anna"), await joined(service, "Ben")
    await service.search(anna, "song")
    request = (await service.request(anna, H(service, SONG.ref), "hi")).request
    await service.vote(ben, request.id, True)
    await service.withdraw(anna, request.id)  # Ben's vote keeps it
    assert [r.id for r in (await service.queue(ben)).queue] == [request.id]
    await service.vote(ben, request.id, False)  # nobody left: withdrawn
    assert (await service.queue(ben)).queue == [] and await service.player_count() == 0

    await service.search(ben, "song")
    other = (await service.request(ben, H(service, OTHER.ref), "from Ben")).request
    for action in ("unplay", "restore"):
        with pytest.raises(PartyError) as err:
            await service.dj_request(other.id, action)  # type: ignore[arg-type]
        assert err.value.code == "conflict"
    await service.dj_request(other.id, "pin")
    await service.dj_request(other.id, "played")
    with pytest.raises(PartyError) as err:
        await service.dj_request(other.id, "pin")
    assert err.value.code == "conflict"
    unplayed = await service.dj_request(other.id, "unplay")
    assert unplayed.status == "queued" and not unplayed.pinned

    # A blocked guest's name and message leave the guests' and the players' views.
    guest_id = (await service.dj_state()).queue[0].supporters[0].guest_id
    await service.dj_guest(guest_id, "block")
    assert (await service.queue(anna)).queue[0].requested_by == []
    assert [r.comment for r in await service.player_list()] == ["fetching"]


async def test_queue_order_and_the_players_comments(
    make: Make, core: FakeCore, clock: FakeClock
) -> None:
    service = await make(show_messages=False)
    anna, tom, zoe, ben = [await joined(service, n) for n in ("Anna", "Tom", "Zoe", "Ben 🎧")]
    for guest in (anna, tom, zoe, ben):
        await service.search(guest, "song")
    core.availability[SONG.ref] = Availability(status="failed", note="no source")
    core.availability[OTHER.ref] = Availability(status="ready")
    first = (await service.request(ben, H(service, OTHER.ref), None)).request
    clock.advance(1)
    voted = (await service.request(anna, H(service, SONG.ref), "for Jan! 🎉")).request
    await service.request(tom, H(service, SONG.ref), None)
    await service.request(zoe, H(service, SONG.ref), None)
    clock.advance(1)
    pinned = (await service.request(ben, H(service, THIRD.ref), None)).request
    await service.dj_request(pinned.id, "pin")

    queue = await service.queue(tom)
    assert [r.id for r in queue.queue] == [pinned.id, voted.id, first.id]
    assert [r.position for r in queue.queue] == [1, 2, 3]
    song = queue.queue[1]
    assert song.requested_by == ["Anna", "Tom", "Zoe"] and song.voted and song.mine
    assert song.message is None  # Tom's own has none; others' are hidden
    assert (await service.queue(anna)).queue[1].message == "for Jan! 🎉"

    rows = await service.player_list()
    assert [r.ref for r in rows] == [THIRD.ref, SONG.ref, OTHER.ref]
    assert [r.comment for r in rows] == [
        "NEXT · fetching · Ben",
        "not found · 3 votes · Anna, Tom +1 · for Jan!",
        "Ben",
    ]
    assert await service.player_count() == 3


async def test_a_load_marks_the_matching_request_played(
    make: Make, core: FakeCore, clock: FakeClock
) -> None:
    service = await make()
    anna = await joined(service, "Anna")
    await service.search(anna, "shine")
    request = (await service.request(anna, H(service, SONG.ref), None)).request
    await service.request(anna, H(service, OTHER.ref), None)
    # The DJ loads the same song from the library: matched by artist, title and mix.
    owned = sample_track(
        "local", "x", title="Shine On", mix="Extended Mix", artists=["Artist"], bpm=124.0
    )
    core.catalog[owned.ref] = owned
    core.bpm[OTHER.ref] = 125.0
    changed = core.changed
    await service.on_loaded(owned.ref, "10.0.0.5:50010")
    assert core.changed > changed

    queue = await service.queue(anna)
    assert [r.ref for r in queue.queue] == [H(service, OTHER.ref)]
    assert queue.now is not None and queue.now.id == request.id
    assert queue.played[0].played_at == clock.time()

    state = await service.dj_state()
    assert state.loads[0].request_id == request.id and state.loads[0].bpm == 124.0
    assert state.reference == state.loads[0]
    assert state.queue[0].fit is not None and state.queue[0].fit.bpm_delta_pct == 0.8

    core.fail_lookup = True
    await service.on_loaded("youtube:nope", None)  # never raises
    assert (await service.dj_state()).loads[0].ref == "youtube:nope"


async def test_unrequested_loads_join_the_played_list_as_dj_picks(
    make: Make, core: FakeCore, clock: FakeClock
) -> None:
    service = await make()
    anna = await joined(service, "Anna")
    await service.search(anna, "song")
    request = (await service.request(anna, H(service, SONG.ref), None)).request
    pick = sample_track("local", "p", title="Pick", artists=["DJ"], bpm=128.0)
    core.catalog[pick.ref] = pick
    await service.on_loaded(pick.ref, None)

    queue = await service.queue(anna)
    assert [r.id for r in queue.queue] == [request.id]  # still waiting
    assert queue.now is not None and queue.now.dj_pick and queue.now.title == "Pick"
    assert [(r.title, r.dj_pick) for r in queue.played] == [("Pick", True)]
    state = await service.dj_state()
    assert state.stats.requests == 1 and state.stats.played == 1
    assert state.played[0].dj_pick and state.loads[0].request_id == state.played[0].id
    assert "DJ's pick" in await service.dj_export_csv()

    # Played again later: it is the one playing now again, not a second row.
    clock.advance(60)
    await service.on_loaded(SONG.ref, None)
    clock.advance(60)
    await service.on_loaded(pick.ref, None)
    queue = await service.queue(anna)
    assert queue.now is not None and queue.now.dj_pick
    assert [r.title for r in queue.played] == ["Pick", "Shine On (Extended Mix)"]

    # Removing answers with its last view; unplaying a pick removes it too.
    removed = await service.dj_request(state.played[0].id, "unplay")
    assert removed.dj_pick
    assert [r.dj_pick for r in (await service.queue(anna)).played] == [False]
    assert (await service.dj_request(request.id, "remove")).id == request.id

    off = await make(show_dj_picks=False)
    other = sample_track("local", "q", title="Other pick", artists=["DJ"])
    core.catalog[other.ref] = other
    await off.on_loaded(other.ref, None)
    assert all(r.title != "Other pick" for r in (await off.dj_state()).played)


async def test_guest_links_follow_the_tunnel(make: Make) -> None:
    service = await make(guest_port=8770)
    code = (await service.dj_state()).session.code
    state = await service.dj_state()
    assert state.guest_url is None
    assert state.local_guest_url == f"http://127.0.0.1:8770/?k={code}"
    service.set_tunnel(TunnelStatus(mode="quick", state="up", url="https://a.trycloudflare.com"))
    assert await service.guest_link() == f"https://a.trycloudflare.com/?k={code}"
    service.set_tunnel(TunnelStatus(mode="off", state="off"))
    service.set_local_urls("http://127.0.0.1:8770", "http://192.168.1.2:8770")
    assert await service.guest_link() == f"http://192.168.1.2:8770/?k={code}"

    open_party = await make(require_code=False)
    open_party.set_tunnel(TunnelStatus(mode="named", state="starting", url="https://r.example"))
    assert await open_party.guest_link() == "https://r.example/"


async def test_the_csv_export_defuses_formulas(make: Make, registry: FakeRegistry) -> None:
    evil = sample_track("beatport", "9", title="-2+3", artists=["+cmd"], bpm=128.0)
    registry.results["beatport"].append(evil)
    service = await make()
    guest = await joined(service, "=HYPERLINK(1)")
    await service.search(guest, "cmd")
    await service.request(guest, H(service, evil.ref), "@SUM(A1)")

    rows = list(csv.reader(io.StringIO(await service.dj_export_csv())))
    assert rows[0][:4] == ["time", "status", "artist", "title"]
    row = dict(zip(rows[0], rows[1], strict=True))
    assert row["artist"] == "'+cmd" and row["title"] == "'-2+3"
    assert row["requesters"] == "'=HYPERLINK(1)"
    assert row["messages"] == "'=HYPERLINK(1): @SUM(A1)"
    assert row["bpm"] == "128" and row["status"] == "queued"
