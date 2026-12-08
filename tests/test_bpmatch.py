"""ISRC matching in the beatportdl resolver (hub/resolve/bpmatch.py): Spotify tracks through
their Beatport match, ahead of ytmatch. The Beatport provider is a fake behind a fake
``call_provider``; downloads use the fake beatportdl of test_beatportdl.py."""

from __future__ import annotations

import dataclasses
import logging
import shutil
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig, ResolveConfig
from hub.core.background import BackgroundTasks
from hub.core.models import Track
from hub.core.registry import NotRunning
from hub.providers.base import AuthExpired, ProviderUnavailable, RateLimited
from hub.resolve.audio_cache import AudioCache, AudioCacheResolver
from hub.resolve.base import (
    AcquisitionFailed,
    BaseResolver,
    NotAcquirable,
)
from hub.resolve.beatportdl import BeatportDlResolver, BeatportDlSettings
from hub.resolve.bpmatch import (
    candidate_of,
    describe_isrc_miss,
    fingerprint,
    lookup_isrc,
    matcher_settings,
    rank_isrc_matches,
    score_isrc_matches,
    score_text_matches,
    text_query,
)
from hub.resolve.chain import ResolverChain
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore
from tests.fakes import FakeClock, MemorySecrets, make_resolver_context, thread_runner
from tests.test_beatportdl import (
    ACCOUNT_VARIABLES,
    AUDIO,
    PASSWORD,
    TRACK_ID,
    USERNAME,
    FakeTool,
    credentials,
    make_fake_tool,
)

ISRC = "GBAAA2600001"
SPOTIFY_KEY = "4uLU6hMCjMI75M1A2tKUQC"


def sp_track(key: str = SPOTIFY_KEY, **overrides: Any) -> Track:
    fields: dict[str, Any] = {
        "provider": "spotify",
        "key": key,
        "title": "Shine On",
        "artists": ["Artist A", "Artist B"],
        "mix": "Extended Mix",
        "duration_ms": 412_000,
        "isrc": ISRC,
    }
    fields.update(overrides)
    return Track(**fields)


def bp_release(key: str = TRACK_ID, **overrides: Any) -> Track:
    fields: dict[str, Any] = {
        "provider": "beatport",
        "key": key,
        "title": "Shine On",
        "artists": ["Artist A", "Artist B"],
        "mix": "Extended Mix",
        "duration_ms": 412_600,
        "isrc": ISRC,
        "web_url": f"https://www.beatport.com/track/shine-on/{key}",
        "extras": {"slug": "shine-on"},
    }
    fields.update(overrides)
    return Track(**fields)


class FakeBeatport:
    """The Beatport provider's ISRC lookup."""

    def __init__(self, tracks: Sequence[Track] = (), error: BaseException | None = None) -> None:
        self.tracks = list(tracks)
        self.error = error
        self.asked: list[str] = []

    async def tracks_by_isrc(self, isrc: str) -> list[Track]:
        self.asked.append(isrc)
        if self.error is not None:
            raise self.error
        return list(self.tracks)


def registry_call(provider: Any, raises: BaseException | None = None) -> Any:
    """``ProviderRegistry.call`` for one provider: what the chain hands resolvers."""
    calls: list[tuple[str, str, float | None]] = []

    async def call(provider_id: str, op: str, fn: Any, *, timeout_s: float | None = None) -> Any:
        calls.append((provider_id, op, timeout_s))
        if raises is not None:
            raise raises
        return await fn(provider)

    call.calls = calls  # type: ignore[attr-defined]
    return call


@pytest.fixture
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeTool:
    return make_fake_tool(tmp_path, monkeypatch)


@dataclasses.dataclass
class Audio:
    cache: AudioCache
    db: Database

    async def via(self, ref: str) -> tuple[str, float] | None:
        row = await self.db.fetchone(
            "SELECT via, confidence FROM audio_links WHERE track_ref = ?", (ref,)
        )
        return None if row is None else (row["via"], row["confidence"])


@pytest.fixture
async def audio(tmp_path: Path) -> AsyncIterator[Audio]:
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    cache = AudioCache(db, tmp_path / "audio", FakeClock(), auto_gc=False, tag_files=False)
    await cache.start()
    try:
        yield Audio(cache, db)
    finally:
        await cache.close()
        await db.close()


_DEFAULT: Any = object()


async def start(
    tmp_path: Path,
    audio: Audio,
    *,
    call: Any,
    secrets: Any = _DEFAULT,
    report: Any = None,
    **settings: Any,
) -> BeatportDlResolver:
    ctx = dataclasses.replace(
        make_resolver_context("beatportdl", ResolveConfig(), tmp_path / "data"),
        settings=BeatportDlSettings(**settings),
        audio_cache=audio.cache,
        secrets=credentials() if secrets is _DEFAULT else secrets,
        call_provider=call,
        report_metadata=report,
    )
    resolver = BeatportDlResolver()
    await resolver.start(ctx)
    return resolver


# --------------------------------------------------------------------------------------
# Matching rules (no processes)
# --------------------------------------------------------------------------------------

MATCHER = matcher_settings(0.85, 3.0)


def ranked_keys(track: Track, found: Sequence[Track]) -> list[str]:
    return [
        bp.key for _, bp in rank_isrc_matches(score_isrc_matches(track, found, MATCHER), MATCHER)
    ]


def test_a_beatport_track_becomes_a_scored_candidate() -> None:
    candidate = candidate_of(bp_release(remixers=["Remixer"], mix="Remixer Remix"))
    assert candidate.title == "Shine On (Remixer Remix)"
    assert candidate.artists == ("Artist A", "Artist B", "Remixer")
    assert candidate.duration_s == 412.6 and candidate.from_isrc_query
    assert candidate_of(bp_release(mix=None, duration_ms=None)).title == "Shine On"


def test_the_same_version_within_the_tolerance_matches() -> None:
    (scored,) = score_isrc_matches(sp_track(), [bp_release()], MATCHER)
    assert not scored[0].rejected and scored[0].confidence >= 0.85
    assert ranked_keys(sp_track(), [bp_release()]) == [TRACK_ID]
    # "Original Mix" is the plain title.
    plain = sp_track(mix=None, duration_ms=300_000)
    assert ranked_keys(plain, [bp_release(mix="Original Mix", duration_ms=301_000)]) == [TRACK_ID]


@pytest.mark.parametrize(
    ("spotify", "beatport", "why"),
    [
        ({"mix": "Radio Edit"}, {"mix": "Extended Mix"}, "is not the"),
        ({}, {"duration_ms": 442_000}, "off by 30 s"),
        ({"artists": ["Somebody Else"]}, {}, "artist mismatch"),
        ({"title": "Shine Off"}, {}, "title mismatch"),
        ({"mix": None}, {"mix": "Dub Mix"}, "dub"),
    ],
)
def test_another_version_is_rejected(
    spotify: dict[str, Any], beatport: dict[str, Any], why: str
) -> None:
    track, release = sp_track(**spotify), bp_release(**beatport)
    scored = score_isrc_matches(track, [release], MATCHER)
    assert scored[0][0].rejected and any(why in r for r in scored[0][0].reasons)
    assert rank_isrc_matches(scored, MATCHER) == []
    assert describe_isrc_miss(ISRC, scored).startswith(
        f"no confident Beatport match for ISRC {ISRC} (1 rejected; first: Artist A, Artist B"
    )


def test_the_closest_release_ranks_first() -> None:
    found = [bp_release("1", duration_ms=414_500), bp_release("2", duration_ms=412_100)]
    assert ranked_keys(sp_track(), found) == ["2", "1"]
    assert describe_isrc_miss(ISRC, []) == f"no Beatport track with ISRC {ISRC}"


def test_the_fingerprint_follows_the_track_and_the_rules() -> None:
    base = fingerprint(sp_track(), MATCHER)
    assert fingerprint(sp_track(), MATCHER) == base
    assert fingerprint(sp_track(duration_ms=200_000), MATCHER) != base
    assert fingerprint(sp_track(), matcher_settings(0.9, 3.0)) != base


async def test_lookup_maps_provider_errors() -> None:
    found = [bp_release(), Track(provider="youtube", key="x", title="x")]
    assert await lookup_isrc(registry_call(FakeBeatport(found)), ISRC, timeout_s=5) == [found[0]]
    with pytest.raises(NotAcquirable, match="no Beatport provider"):
        await lookup_isrc(None, ISRC, timeout_s=5)
    with pytest.raises(NotAcquirable, match="not running"):
        await lookup_isrc(registry_call(None, NotRunning("not running")), ISRC, timeout_s=5)
    with pytest.raises(NotAcquirable, match="not logged in"):
        await lookup_isrc(registry_call(None, AuthExpired("no token")), ISRC, timeout_s=5)
    with pytest.raises(NotAcquirable, match="cannot look ISRCs up"):
        await lookup_isrc(registry_call(object()), ISRC, timeout_s=5)
    with pytest.raises(AcquisitionFailed, match="rate limit") as limited:
        await lookup_isrc(registry_call(None, RateLimited(120.0)), ISRC, timeout_s=5)
    assert limited.value.retry_after == 120.0
    with pytest.raises(AcquisitionFailed, match="timed out"):
        await lookup_isrc(registry_call(None, TimeoutError()), ISRC, timeout_s=5)
    with pytest.raises(AcquisitionFailed, match="HTTP 503"):
        await lookup_isrc(registry_call(None, ProviderUnavailable("HTTP 503")), ISRC, timeout_s=5)
    call = registry_call(FakeBeatport())
    await lookup_isrc(call, ISRC, timeout_s=7)
    assert call.calls == [("beatport", "lookup", 7)]


# --------------------------------------------------------------------------------------
# The resolver, with the fake beatportdl
# --------------------------------------------------------------------------------------


async def test_which_tracks_are_matched(tmp_path: Path, audio: Audio) -> None:
    resolver = await start(tmp_path, audio, call=registry_call(FakeBeatport()))
    assert resolver.handles(bp_release())
    assert resolver.handles(sp_track())
    assert resolver.handles(sp_track(isrc="gb-aaa-26-00001"))
    assert not resolver.handles(sp_track(isrc=None))
    assert not resolver.handles(sp_track(isrc="not an isrc"))
    # YouTube tracks: only as a fallback, by a text search (match_youtube).
    youtube = Track(provider="youtube", key="dQw4w9WgXcQ", title="x", isrc=ISRC)
    assert resolver.handles(youtube) and resolver.is_fallback(youtube)
    assert not resolver.is_fallback(sp_track())
    no_youtube = await start(tmp_path, audio, call=None, match_youtube=False)
    assert not no_youtube.handles(Track(provider="youtube", key="dQw4w9WgXcQ", title="x"))
    off = await start(tmp_path, audio, call=None, match_isrc=False)
    assert not off.handles(sp_track()) and off.handles(bp_release())
    with pytest.raises(NotAcquirable, match="is not a Beatport track"):
        await off.prepare(sp_track())
    youtube_too = await start(tmp_path, audio, call=None, match_providers=["spotify", "youtube"])
    assert youtube_too.handles(Track(provider="youtube", key="dQw4w9WgXcQ", title="x", isrc=ISRC))


async def test_a_spotify_track_is_downloaded_from_its_beatport_match(
    tmp_path: Path, audio: Audio, fake: FakeTool
) -> None:
    beatport = FakeBeatport([bp_release()])
    resolver = await start(tmp_path, audio, call=registry_call(beatport), binary=fake.argv)
    track = sp_track()

    await resolver.prepare(track)

    assert beatport.asked == [ISRC]
    (run,) = fake.runs()
    assert run["argv"] == [f"https://www.beatport.com/track/shine-on/{TRACK_ID}"]
    stored = await audio.cache.info(f"beatport:{TRACK_ID}")  # the provider's own ref plays it
    linked = await audio.cache.info(track.ref)
    assert stored is not None and linked is not None and linked.sha256 == stored.sha256
    assert linked.path.read_bytes() == (AUDIO / "tone.m4a").read_bytes()  # AAC, as delivered
    via, confidence = await audio.via(track.ref)  # type: ignore[misc]
    assert via == "beatportdl" and 0.85 <= confidence <= 1.0

    # Another Spotify copy of the recording links the same file: no second download.
    other = sp_track("0000000000000000000002")
    await resolver.prepare(other)
    assert len(fake.runs()) == 1
    assert (await audio.cache.info(other.ref)).sha256 == stored.sha256  # type: ignore[union-attr]
    await resolver.prepare(track)  # already there: nothing is looked up again
    assert beatport.asked == [ISRC, ISRC]


async def test_no_confident_match_is_remembered(
    tmp_path: Path, audio: Audio, fake: FakeTool, caplog: pytest.LogCaptureFixture
) -> None:
    beatport = FakeBeatport([bp_release(mix="Radio Edit", duration_ms=210_000)])
    resolver = await start(tmp_path, audio, call=registry_call(beatport), binary=fake.argv)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(NotAcquirable, match="no confident Beatport match") as first:
            await resolver.prepare(sp_track())
        with pytest.raises(NotAcquirable) as again:
            await resolver.prepare(sp_track())
    assert str(again.value) == str(first.value)
    assert beatport.asked == [ISRC]  # the miss was remembered
    assert fake.runs() == [] and not caplog.records
    assert (tmp_path / "data" / "isrc-negative.json").is_file()

    # The track changed (Spotify now says Radio Edit): looked up again, and it matches.
    await resolver.prepare(sp_track(duration_ms=210_500, mix="Radio Edit"))
    assert len(beatport.asked) == 2 and len(fake.runs()) == 1


async def test_without_credentials_ytmatch_takes_over_quietly(
    tmp_path: Path, audio: Audio, fake: FakeTool, caplog: pytest.LogCaptureFixture
) -> None:
    beatport = FakeBeatport([bp_release()])
    resolver = await start(
        tmp_path, audio, call=registry_call(beatport), secrets=MemorySecrets(), binary=fake.argv
    )
    with caplog.at_level(logging.WARNING):
        with pytest.raises(NotAcquirable, match="no Beatport credentials"):
            await resolver.prepare(sp_track())
    assert beatport.asked == [] and fake.runs() == [] and not caplog.records


async def test_a_rate_limit_is_transient_and_not_remembered(
    tmp_path: Path, audio: Audio, fake: FakeTool
) -> None:
    beatport = FakeBeatport([bp_release()], error=RateLimited(90.0))
    call = registry_call(beatport)
    resolver = await start(tmp_path, audio, call=call, binary=fake.argv)
    with pytest.raises(AcquisitionFailed) as caught:
        await resolver.prepare(sp_track())
    assert caught.value.retry_after == 90.0
    beatport.error = None
    await resolver.prepare(sp_track())
    assert len(beatport.asked) == 2 and len(fake.runs()) == 1


async def test_a_refused_download_tries_the_next_release_and_is_not_remembered(
    tmp_path: Path, audio: Audio, fake: FakeTool
) -> None:
    fake.scenario("territory")
    beatport = FakeBeatport([bp_release("17000001"), bp_release("17000002", duration_ms=413_000)])
    resolver = await start(tmp_path, audio, call=registry_call(beatport), binary=fake.argv)
    with pytest.raises(NotAcquirable, match="Beatport match not downloadable") as caught:
        await resolver.prepare(sp_track())
    assert "17000001: not available in your territory" in str(caught.value)
    assert [run["argv"][0].rsplit("/", 1)[1] for run in fake.runs()] == ["17000001", "17000002"]
    fake.scenario("ok")
    await resolver.prepare(sp_track())  # not remembered as a miss
    assert await audio.cache.info(sp_track().ref) is not None


async def test_the_match_reports_its_bpm_and_key_even_when_it_cannot_be_downloaded(
    tmp_path: Path, audio: Audio, fake: FakeTool
) -> None:
    fake.scenario("territory")
    reported: list[tuple[str, Track]] = []

    async def report(track_ref: str, match: Track) -> None:
        reported.append((track_ref, match))

    best = bp_release(bpm=126.0, key_camelot="8A", key_text="A min")
    beatport = FakeBeatport([best])
    resolver = await start(
        tmp_path, audio, call=registry_call(beatport), report=report, binary=fake.argv
    )
    with pytest.raises(NotAcquirable, match="not downloadable"):
        await resolver.prepare(sp_track())
    assert reported == [(sp_track().ref, best)]


# --------------------------------------------------------------------------------------
# In the chain: before ytmatch, and for stream on load (acquire_now)
# --------------------------------------------------------------------------------------


class FakeYtMatch(BaseResolver):
    """Stores a tone for any Spotify track, as ytmatch's YouTube match would."""

    id = "ytmatch"

    def __init__(self) -> None:
        super().__init__()
        self.prepared: list[str] = []

    def handles(self, track: Track) -> bool:
        return track.provider == "spotify"

    async def prepare(self, track: Track) -> None:
        self.prepared.append(track.ref)
        cache = self.ctx.audio_cache
        assert cache is not None
        work = cache.work_dir()
        copy = work / "tone.m4a"
        shutil.copyfile(AUDIO / "tone.m4a", copy)
        await cache.store(track.ref, copy, ext="m4a", source="fake", via=self.id)


@pytest.fixture
def secrets_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SecretsStore:
    for name in ACCOUNT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return SecretsStore(tmp_path / "secrets", use_keyring=False)


async def run_chain(
    tmp_path: Path, audio: Audio, fake: FakeTool, store: SecretsStore, beatport: FakeBeatport
) -> tuple[Any, FakeYtMatch]:
    ytmatch = FakeYtMatch()
    factories: dict[str, Any] = {
        "cache": AudioCacheResolver,
        "beatportdl": BeatportDlResolver,
        "ytmatch": lambda: ytmatch,
    }
    config = HubConfig(
        resolve=ResolveConfig(order=["cache", "beatportdl", "ytmatch"], prepare_workers=1),
        resolvers={"beatportdl": {"binary": fake.argv}},
    )
    chain = ResolverChain(
        config=config,
        clock=FakeClock(),
        log=logging.getLogger("test.bpmatch.chain"),
        runner=thread_runner,
        data_dir=tmp_path / "chain",
        background=BackgroundTasks(logging.getLogger("test.bpmatch.bg")),
        index_for=lambda _pid: None,
        factories=factories,
        audio_cache=audio.cache,
        secrets=store,
        provider_call=registry_call(beatport),
    )
    await chain.start()
    return chain, ytmatch


async def test_the_chain_gets_spotify_tracks_from_beatport_before_youtube(
    tmp_path: Path, audio: Audio, fake: FakeTool, secrets_store: SecretsStore
) -> None:
    await secrets_store.set("beatport.username", USERNAME)
    await secrets_store.set("beatport.password", PASSWORD)
    chain, ytmatch = await run_chain(
        tmp_path, audio, fake, secrets_store, FakeBeatport([bp_release()])
    )
    try:
        assert chain.can_acquire(sp_track())
        outcome = await chain.acquire_now(sp_track())  # what stream on load runs
        assert outcome is not None and (outcome.status, outcome.resolver) == (
            "resolved",
            "beatportdl",
        )
        assert ytmatch.prepared == []
        hit = await chain.resolve(sp_track(), budget_s=5)
        assert hit is not None and hit[0] == "cache" and hit[1].ext == "m4a"
        assert (await audio.via(sp_track().ref))[0] == "beatportdl"  # type: ignore[index]
    finally:
        await chain.stop()


async def test_the_chain_falls_back_to_ytmatch_without_beatport_credentials(
    tmp_path: Path,
    audio: Audio,
    fake: FakeTool,
    secrets_store: SecretsStore,
    caplog: pytest.LogCaptureFixture,
) -> None:
    beatport = FakeBeatport([bp_release()])
    chain, ytmatch = await run_chain(tmp_path, audio, fake, secrets_store, beatport)
    try:
        with caplog.at_level(logging.WARNING):
            outcome = await chain.acquire_now(sp_track())
        assert outcome is not None and (outcome.status, outcome.resolver) == (
            "resolved",
            "ytmatch",
        )
        assert ytmatch.prepared == [sp_track().ref] and beatport.asked == []
        assert fake.runs() == [] and not caplog.records
    finally:
        await chain.stop()


def test_the_isrc_never_vouches_for_the_version() -> None:
    # Spotify's plain title without a length, against Beatport's Extended Mix of the same
    # ISRC: the version is unverified and nothing proves it, so no match.
    plain = sp_track(mix=None, duration_ms=None)
    (scored,) = score_isrc_matches(plain, [bp_release()], MATCHER)
    assert scored[0].rejected and "version not proven by duration" in scored[0].reasons
    # And an Extended Mix never stands in for a Radio Edit.
    radio = sp_track(mix="Radio Edit", duration_ms=None)
    (scored,) = score_isrc_matches(radio, [bp_release()], MATCHER)
    assert scored[0].rejected
    # Among the versions of one ISRC, the one whose mix agrees wins.
    ranked = rank_isrc_matches(
        score_isrc_matches(
            sp_track(), [bp_release("1", mix="Radio Edit"), bp_release("2")], MATCHER
        ),
        MATCHER,
    )
    assert [bp.key for _, bp in ranked] == ["2"]


def test_a_youtube_track_matches_beatport_by_artist_title_and_length() -> None:
    video = Track(
        provider="youtube",
        key="dQw4w9WgXcQ",
        title="Shine On",
        artists=["Artist A", "Artist B"],
        mix="Extended Mix",
        duration_ms=413_000,
    )
    assert text_query(video) == "Artist A Artist B Shine On Extended Mix"
    strict = matcher_settings(0.92, 3.0)
    found = [bp_release("1", duration_ms=300_000), bp_release("2"), bp_release("3", mix=None)]
    ranked = rank_isrc_matches(score_text_matches(video, found, strict), strict)
    assert [bp.key for _, bp in ranked] == ["2"]  # the length and the mix decide
    # No length on the YouTube side: nothing is confident enough.
    unknown = video.model_copy(update={"duration_ms": None})
    assert not rank_isrc_matches(score_text_matches(unknown, found, strict), strict)
