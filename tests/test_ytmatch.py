"""Tests for the ytmatch resolver (``hub/resolve/match.py``): the YouTube cross-provider
matcher that makes Spotify and Beatport tracks playable.

The table tests replay real YouTube Music search results recorded on 2026-10-24 with
ytmusicapi 1.12.3 (``tests/fixtures/ytmatch/*.json``, trimmed to the fields the matcher
reads): the exact queries ``build_queries`` produces for the tracks below, songs and videos.
Everything else uses hand-written candidates. Nothing here touches the network unless
``--live`` is given.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import locale
import logging
import os
import shutil
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig
from hub.core.models import Track
from hub.resolve import match as ytmatch
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import (
    AcquisitionFailed,
    AudioCacheAPI,
    AudioExt,
    CachedAudio,
    FileAudioSource,
    NotAcquirable,
    ResolverContext,
)
from hub.resolve.match import (
    Candidate,
    Downloader,
    MatchScore,
    YtMatchResolver,
    YtMatchSettings,
    YtMusicSearchClient,
    best_match,
    build_queries,
    candidates_from_results,
    describe_miss,
    isrc_query,
    normalize_isrc,
    rank_matches,
    score,
)
from hub.resolve.ytdlp import AcquiredFile, YtDlpSettings
from hub.storage.db import Database
from tests.conftest import AUDIO_FIXTURES, FIXTURES
from tests.fakes import FakeClock, make_resolver_context

YTMATCH_FIXTURES = FIXTURES / "ytmatch"
SETTINGS = YtMatchSettings()
ATV = ytmatch.VIDEO_TYPE_ATV
OMV = ytmatch.VIDEO_TYPE_OMV
UGC = ytmatch.VIDEO_TYPE_UGC


# --------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def offline(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without --live nothing may reach YouTube: the real downloader and the real ytmusicapi
    client fail loudly when a test forgets to replace them."""
    if request.node.get_closest_marker("live") is not None:
        return

    async def no_download(video_id: str, *args: Any, **kwargs: Any) -> AcquiredFile:
        raise AssertionError(f"offline test tried to download {video_id}")

    def no_ytmusic(language: str, session: Any) -> Any:
        raise AssertionError("offline test tried to create a YTMusic client")

    monkeypatch.setattr(ytmatch.ytdlp, "download_youtube_audio", no_download)
    monkeypatch.setattr(ytmatch, "create_ytmusic", no_ytmusic)


def load_fixture(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (YTMATCH_FIXTURES / f"{name}.json").read_text(encoding="utf-8")
    )
    return data


def search_table(name: str) -> dict[tuple[str, str], list[dict[str, Any]]]:
    return {(s["query"], s["filter"]): s["results"] for s in load_fixture(name)["searches"]}


def recorded_pool(name: str, for_track: Track) -> list[Candidate]:
    """Every recorded candidate of a fixture, in recording order, the way the resolver
    builds them (the top row of the track's own ISRC search is the ISRC hit)."""
    isrc = isrc_query(for_track.isrc)
    pool: list[Candidate] = []
    seen: set[str] = set()
    for search in load_fixture(name)["searches"]:
        rows = candidates_from_results(
            search["results"],
            result_type="song" if search["filter"] == "songs" else "video",
            from_isrc_query=search["query"] == isrc,
            limit=10,
        )
        for candidate in rows:
            if candidate.video_id not in seen:
                seen.add(candidate.video_id)
                pool.append(candidate)
    return pool


def mk_track(provider: str = "beatport", key: str = "1", **fields: Any) -> Track:
    return Track(provider=provider, key=key, **fields)


def song(
    title: str,
    artists: list[str],
    duration_s: float | None,
    *,
    video_id: str = "song0000001",
    album: str | None = None,
    isrc_hit: bool = False,
) -> Candidate:
    return Candidate(
        video_id=video_id,
        title=title,
        artists=tuple(artists),
        album=album,
        duration_s=duration_s,
        result_type="song",
        video_type=ATV,
        from_isrc_query=isrc_hit,
    )


def video(
    title: str,
    duration_s: float | None,
    *,
    channel: str | None = None,
    artists: list[str] | None = None,
    video_id: str = "video000001",
    video_type: str = UGC,
    isrc_hit: bool = False,
) -> Candidate:
    return Candidate(
        video_id=video_id,
        title=title,
        artists=tuple(artists if artists is not None else ([channel] if channel else [])),
        duration_s=duration_s,
        result_type="video",
        channel=channel,
        video_type=video_type,
        from_isrc_query=isrc_hit,
    )


COLA = mk_track(
    "spotify", "spotify:track:cola", title="Cola", artists=["CamelPhat"], duration_ms=224_000
)


def cola_song(title: str = "Cola", duration_s: float | None = 224, **kw: Any) -> Candidate:
    kw.setdefault("artists", ["CamelPhat", "Elderbrook"])
    artists = kw.pop("artists")
    return song(title, artists, duration_s, **kw)


class ReplaySearch:
    """SearchClient that answers from a recorded fixture; unknown queries find nothing."""

    def __init__(
        self,
        table: dict[tuple[str, str], list[dict[str, Any]]] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.table = table or {}
        self.error = error
        self.calls: list[tuple[str, str, int]] = []
        self.closed = False

    def search(self, query: str, filter: str, limit: int) -> list[Any]:
        self.calls.append((query, filter, limit))
        if self.error is not None:
            raise self.error
        return [dict(row) for row in self.table.get((query, filter), [])]

    def close(self) -> None:
        self.closed = True


class FakeAudioCache:
    """AudioCacheAPI over a temp dir: content-addressed files plus ref links. Like the real
    cache, ``work_dir()`` hands out a new directory on every call and ``link()`` raises
    ValueError for content it does not have."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.work_root = root / "work"
        self.issued: list[Path] = []  # every work dir handed out
        self.files: dict[str, CachedAudio] = {}
        self.links: dict[str, tuple[str, str, float]] = {}  # ref -> (sha256, via, confidence)
        self.stored: list[tuple[str, str, str, float]] = []  # (ref, source, via, confidence)

    def work_dir(self) -> Path:
        self.work_root.mkdir(parents=True, exist_ok=True)
        path = Path(tempfile.mkdtemp(prefix="w-", dir=self.work_root))
        self.issued.append(path)
        return path

    def leftovers(self) -> list[Path]:
        return list(self.work_root.iterdir()) if self.work_root.exists() else []

    async def lookup(self, track_ref: str) -> FileAudioSource | None:
        entry = await self.info(track_ref)
        if entry is None:
            return None
        return FileAudioSource(entry.path, size=entry.size, ext=entry.ext, resolver_id="cache")

    async def info(self, track_ref: str) -> CachedAudio | None:
        link = self.links.get(track_ref)
        return self.files.get(link[0]) if link else None

    async def store(
        self,
        track_ref: str,
        file: Path,
        *,
        ext: AudioExt,
        source: str,
        via: str,
        confidence: float = 1.0,
        meta: Any = None,
    ) -> CachedAudio:
        data = await asyncio.to_thread(file.read_bytes)
        sha = hashlib.sha256(data).hexdigest()
        dest = self.root / "audio" / f"{sha}.{ext}"
        await asyncio.to_thread(dest.parent.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread(os.replace, file, dest)
        entry = CachedAudio(
            sha256=sha,
            path=dest,
            size=len(data),
            ext=ext,
            source=source,
            acquired_at=datetime.now(UTC),
        )
        self.files[sha] = entry
        self.links[track_ref] = (sha, via, confidence)
        self.stored.append((track_ref, source, via, confidence))
        return entry

    async def link(self, track_ref: str, sha256: str, *, via: str, confidence: float = 1.0) -> None:
        if sha256 not in self.files:
            raise ValueError(f"no cached audio with sha256 {sha256}")
        self.links[track_ref] = (sha256, via, confidence)

    async def begin_fill(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def reopen(self, locator: dict[str, Any]) -> None:
        return None


class FakeDownloader:
    """Stands in for ``ytdlp.download_youtube_audio``: writes a small fake .m4a."""

    def __init__(
        self,
        *,
        durations: dict[str, float] | None = None,
        errors: dict[str, Exception] | None = None,
        delay_s: float = 0.0,
    ) -> None:
        self.durations = durations or {}
        self.errors = errors or {}
        self.delay_s = delay_s
        self.calls: list[tuple[str, Path, YtDlpSettings]] = []
        self.cache_dirs: list[Path | None] = []

    async def __call__(
        self,
        video_id: str,
        out_dir: Path,
        *,
        settings: YtDlpSettings,
        run_sync: Any,
        log: logging.Logger,
        cache_dir: Path | None = None,
    ) -> AcquiredFile:
        self.calls.append((video_id, out_dir, settings))
        self.cache_dirs.append(cache_dir)
        if self.delay_s:
            await asyncio.sleep(self.delay_s)
        if video_id in self.errors:
            raise self.errors[video_id]
        path = out_dir / f"{video_id}.m4a"
        payload = b"fake m4a audio of " + video_id.encode()
        await asyncio.to_thread(path.write_bytes, payload)
        return AcquiredFile(
            path=path,
            ext="m4a",
            size=len(payload),
            duration_s=self.durations.get(video_id),
            format_id="140",
            codec="mp4a.40.2",
            abr_kbps=129.5,
            transcoded=False,
        )


async def start_resolver(
    tmp_path: Path,
    client: Any,
    *,
    cache: AudioCacheAPI | None = None,
    downloader: Downloader | None = None,
    settings: Any = None,
    clock: FakeClock | None = None,
    runner: Any = None,
    data_dir: Path | None = None,
) -> tuple[YtMatchResolver, ResolverContext]:
    ctx = make_resolver_context(
        "ytmatch", HubConfig().resolve, data_dir or tmp_path / "ytmatch", clock=clock
    )
    ctx = dataclasses.replace(ctx, settings=settings, audio_cache=cache)
    if runner is not None:
        ctx = dataclasses.replace(ctx, run_sync=runner)
    resolver = YtMatchResolver(search_client=client, downloader=downloader)
    await resolver.start(ctx)
    return resolver, ctx


def journal(ctx: ResolverContext) -> list[dict[str, Any]]:
    path = ctx.data_dir / "matches.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def ids(scores: list[MatchScore]) -> list[str]:
    return [s.candidate.video_id for s in scores]


# --------------------------------------------------------------------------------------
# Queries
# --------------------------------------------------------------------------------------


def test_normalize_isrc() -> None:
    assert normalize_isrc("audcb1701556") == "AUDCB1701556"
    assert normalize_isrc("AU-DCB-17-01556") == "AUDCB1701556"
    assert normalize_isrc(" US RC1 17 00001 ") == "USRC11700001"
    assert normalize_isrc("not an isrc") is None
    assert normalize_isrc("") is None
    assert normalize_isrc(None) is None
    assert isrc_query("AUDCB1701556") == '"AUDCB1701556"'
    assert isrc_query("garbage") is None


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        pytest.param(
            dict(
                title="Hypnotized",
                artists=["Purple Disco Machine", "Sophie and the Giants"],
                mix="Extended Mix",
                isrc="AUDCB1701556",
            ),
            [
                '"AUDCB1701556"',
                "Purple Disco Machine Sophie and the Giants Hypnotized Extended Mix",
                "Purple Disco Machine Hypnotized",
            ],
            id="isrc-first-then-full-then-loose",
        ),
        pytest.param(
            dict(title="Strobe", artists=["deadmau5"], mix="Original Mix"),
            ["deadmau5 Strobe"],
            id="original-mix-omitted-and-deduplicated",
        ),
        pytest.param(
            dict(title="Cola", artists=["CamelPhat"], mix="Original"),
            ["CamelPhat Cola"],
            id="original-omitted",
        ),
        pytest.param(
            dict(title="Titanium (feat. Sia)", artists=["David Guetta"]),
            ["David Guetta Titanium"],
            id="featuring-credit-dropped",
        ),
        pytest.param(
            dict(title="Cola (Club Mix)", artists=["CamelPhat", "Elderbrook"]),
            ["CamelPhat Elderbrook Cola Club Mix", "CamelPhat Cola"],
            id="mix-embedded-in-title",
        ),
        pytest.param(
            dict(title="Cola", artists=["CamelPhat", "Elderbrook"], mix="Remix", remixers=["ZHU"]),
            ["CamelPhat Elderbrook Cola ZHU Remix", "CamelPhat Cola"],
            id="remixer-added-when-mix-omits-it",
        ),
        pytest.param(
            dict(title="  Grey\x00 ", artists=["Kölsch", "kölsch", "Agoria", "Third"]),
            ["Kölsch Agoria Grey", "Kölsch Grey"],
            id="sanitized-two-distinct-artists",
        ),
        pytest.param(
            dict(title="Insomnia (Remastered 2009)", artists=["Faithless"], isrc="bad"),
            ["Faithless Insomnia"],
            id="invalid-isrc-skipped-decoration-dropped",
        ),
    ],
)
def test_build_queries(fields: dict[str, Any], expected: list[str]) -> None:
    assert build_queries(mk_track(**fields)) == expected


# --------------------------------------------------------------------------------------
# ytmusicapi rows -> candidates
# --------------------------------------------------------------------------------------


def test_candidates_from_results_maps_songs_and_videos() -> None:
    rows: list[Any] = [
        {
            "resultType": "song",
            "videoId": "o5PVzsGRbm8",
            "videoType": ATV,
            "title": "Cola",
            "artists": [{"name": "CamelPhat", "id": "x"}, {"name": "Elderbrook"}],
            "album": {"name": "Cola", "id": "y"},
            "duration": "3:44",
            "duration_seconds": 224,
        },
        {"resultType": "song", "videoId": "bad id", "title": "Broken"},
        {"resultType": "song", "videoId": "o5PVzsGRbm8", "title": "Duplicate"},
        {"resultType": "song", "videoId": "greyedout01", "title": "Gone", "isAvailable": False},
        {
            "resultType": "video",
            "videoId": "episode0001",
            "title": "Pod",
            "videoType": "MUSIC_VIDEO_TYPE_PODCAST_EPISODE",
        },
        {"resultType": "album", "videoId": "albumrow001", "title": "Album"},
        "not a row",
        {
            "videoId": "noTypeRow01",
            "title": "Cola (Club Mix)",
            "duration": "1:06:56",
            "artists": [{"name": "  CamelPhat "}, {"id": 5}],
        },
        {
            "resultType": "video",
            "videoId": "LcNXG-6SqWA",
            "videoType": OMV,
            "title": "Cola",
            "artists": [{"name": "CamelPhat"}, {"name": "Elderbrook"}],
            "duration_seconds": 229,
        },
        {
            "resultType": "video",
            "videoId": "z-6ehy8wsc8",
            "videoType": UGC,
            "title": "CamelPhat x Elderbrook – Cola",
            "artists": [{"name": "Bakelit Records"}],
            "duration": "6:56",
        },
        {"resultType": "song", "videoId": "noDuration1", "title": "Cola", "duration": "soon"},
    ]
    songs = candidates_from_results(rows, result_type="song", from_isrc_query=True)
    assert [c.video_id for c in songs] == [
        "o5PVzsGRbm8",
        "noTypeRow01",
        "LcNXG-6SqWA",
        "z-6ehy8wsc8",
        "noDuration1",
    ]
    first, untyped, omv, ugc, no_duration = songs
    assert first == Candidate(
        video_id="o5PVzsGRbm8",
        title="Cola",
        artists=("CamelPhat", "Elderbrook"),
        album="Cola",
        duration_s=224.0,
        result_type="song",
        from_isrc_query=True,
        video_type=ATV,
    )
    # Only the top row is the ISRC hit; a row without resultType takes the filter's type.
    assert [c.from_isrc_query for c in songs] == [True, False, False, False, False]
    assert untyped.result_type == "song" and untyped.duration_s == 4016.0
    assert untyped.artists == ("CamelPhat",)
    # Official videos list artists; a plain upload's first "artist" is its channel.
    assert omv.result_type == "video" and omv.channel is None
    assert ugc.channel == "Bakelit Records" and ugc.duration_s == 416.0
    assert no_duration.duration_s is None
    assert len(candidates_from_results(rows, result_type="video", limit=2)) == 2


# --------------------------------------------------------------------------------------
# Recorded YouTube Music results
# --------------------------------------------------------------------------------------

RECORDED_CASES = [
    # Cola: plain song = 3:44 edit, Club Mix = 6:56, official remixes, a slowed mashup and
    # a same-title song by Bitter Sweet Monday (3:47).
    pytest.param(
        "cola",
        mk_track(
            title="Cola", artists=["CamelPhat", "Elderbrook"], mix="Club Mix", duration_ms=416_000
        ),
        "zWewruOuOHo",
        id="cola-club-mix",
    ),
    pytest.param(
        "cola",
        mk_track("spotify", "spotify:track:a", title="Cola", artists=["CamelPhat"]),
        "o5PVzsGRbm8",
        id="cola-spotify-export-no-duration",
    ),
    pytest.param(
        "cola",
        mk_track(
            title="Cola",
            artists=["CamelPhat", "Elderbrook"],
            mix="ZHU Remix",
            remixers=["ZHU"],
            duration_ms=327_000,
        ),
        "o-gQP_6Zwc8",
        id="cola-zhu-remix",
    ),
    pytest.param(
        "cola",
        mk_track(
            title="Cola",
            artists=["CamelPhat", "Elderbrook"],
            mix="ARTBAT Extended Remix",
            remixers=["ARTBAT"],
            duration_ms=306_000,
        ),
        "rijxNPxpxIQ",
        id="cola-artbat-extended-remix",
    ),
    pytest.param(
        "cola",
        mk_track(
            "spotify",
            "spotify:track:b",
            title="Cola",
            artists=["CamelPhat", "Elderbrook"],
            duration_ms=227_000,
        ),
        "o5PVzsGRbm8",
        id="cola-same-title-other-artist-is-closer-in-length",
    ),
    # Levels: Radio Edit 3:20 vs the original 5:39; cover bands; an 8D upload of exactly
    # the radio edit's length.
    pytest.param(
        "levels",
        mk_track(
            "spotify",
            "spotify:track:c",
            title="Levels",
            artists=["Avicii"],
            mix="Radio Edit",
            duration_ms=199_906,
        ),
        "xAgv1mAyxr8",
        id="levels-radio-edit",
    ),
    pytest.param(
        "levels",
        mk_track("spotify", "spotify:track:d", title="Levels", artists=["Avicii"]),
        "wDuoOapZ9Z0",
        id="levels-original-no-duration",
    ),
    pytest.param(
        "levels",
        mk_track(
            "spotify", "spotify:track:d2", title="Levels", artists=["Avicii"], duration_ms=339_000
        ),
        "wDuoOapZ9Z0",
        id="levels-original-by-duration",
    ),
    # Strobe: 10:35 original, Club Edit, Radio Edit, a cover, and Dom & Roland's "Strobe".
    pytest.param(
        "strobe",
        mk_track(title="Strobe", artists=["deadmau5"], mix="Original Mix", duration_ms=637_000),
        "9P5gQXslrR0",
        id="strobe-original-mix-song-beats-official-video",
    ),
    pytest.param(
        "strobe",
        mk_track(title="Strobe", artists=["deadmau5"], mix="Club Edit", duration_ms=382_000),
        "fi6-6hPM7XA",
        id="strobe-club-edit-first-of-two-identical-songs",
    ),
    pytest.param(
        "strobe",
        mk_track(title="Strobe", artists=["deadmau5"], mix="Radio Edit", duration_ms=214_000),
        "GiT7fhfTrPQ",
        id="strobe-radio-edit",
    ),
    pytest.param(
        "strobe",
        mk_track(title="Strobe", artists=["deadmau5"], duration_ms=359_000),
        None,
        id="strobe-only-dom-and-roland-has-that-length",
    ),
    # Don't You Worry Child: the plain song is the extended version.
    pytest.param(
        "dont_you_worry_child",
        mk_track(
            title="Don't You Worry Child",
            artists=["Swedish House Mafia", "John Martin"],
            mix="Extended Mix",
            duration_ms=403_000,
        ),
        "_LqwxOVzQnQ",
        id="dywc-extended-mix-proven-by-duration",
    ),
    pytest.param(
        "dont_you_worry_child",
        mk_track(
            title="Don't You Worry Child",
            artists=["Swedish House Mafia", "John Martin"],
            mix="Radio Edit",
            duration_ms=213_000,
        ),
        "vRqbSgp8w38",
        id="dywc-radio-edit",
    ),
    # The Motto: sped-up, slowed, bass-boosted and pitched uploads; accented artist.
    pytest.param(
        "the_motto",
        mk_track("spotify", "spotify:track:e", title="The Motto", artists=["Tiësto"]),
        "tWIJFhZ69_U",
        id="motto-no-duration",
    ),
    pytest.param(
        "the_motto",
        mk_track(title="The Motto", artists=["Tiesto", "Ava Max"], duration_ms=165_000),
        "tWIJFhZ69_U",
        id="motto-unaccented-artist",
    ),
    pytest.param(
        "the_motto",
        mk_track(
            "spotify", "spotify:track:f", title="The Motto", artists=["Tiësto"], mix="Sped Up"
        ),
        None,
        id="motto-sped-up-only-fan-uploads",
    ),
    # Grey: accents, two releases of one recording, an orchestral version credited to
    # "Symphony of Unity, Kölsch", a DJ-mix version.
    pytest.param(
        "grey",
        mk_track(
            "spotify", "spotify:track:g", title="Grey", artists=["Kölsch"], duration_ms=294_000
        ),
        "p4pfOnfEu1M",
        id="grey-accented",
    ),
    pytest.param(
        "grey",
        mk_track("spotify", "spotify:track:h", title="Grey", artists=["Kolsch"]),
        "p4pfOnfEu1M",
        id="grey-unaccented-no-duration",
    ),
    pytest.param(
        "grey",
        mk_track(
            "spotify", "spotify:track:h2", title="Grey", artists=["Kolsch"], duration_ms=291_500
        ),
        "miPvguhev50",
        id="grey-other-release-by-duration",
    ),
    # Hypnotized: ISRC hits, a Roosevelt remix, same-title songs by other artists.
    pytest.param(
        "hypnotized",
        mk_track(
            title="Hypnotized",
            artists=["Purple Disco Machine", "Sophie and the Giants"],
            mix="Extended Mix",
            isrc="AUDCB1701556",
            duration_ms=346_000,
        ),
        "BzL2nMQO3mM",
        id="hypnotized-isrc-extended-mix",
    ),
    pytest.param(
        "hypnotized",
        mk_track(
            "spotify",
            "spotify:track:i",
            title="Hypnotized",
            artists=["Purple Disco Machine"],
            isrc="AUDCB1701555",
        ),
        "91jpOlo3M3Y",
        id="hypnotized-isrc-no-duration",
    ),
    pytest.param(
        "hypnotized",
        mk_track(
            title="Hypnotized",
            artists=["Purple Disco Machine", "Sophie and the Giants"],
            mix="Roosevelt Extended Remix",
            remixers=["Roosevelt"],
            duration_ms=319_000,
        ),
        "2PN8N7FvY2U",
        id="hypnotized-roosevelt-extended-mix",
    ),
]


@pytest.mark.parametrize(("fixture", "track", "expected"), RECORDED_CASES)
def test_best_match_on_recorded_results(fixture: str, track: Track, expected: str | None) -> None:
    pool = recorded_pool(fixture, track)
    best = best_match(track, pool, SETTINGS)
    assert (best.candidate.video_id if best else None) == expected, (
        best.reasons if best else describe_miss([score(track, c, SETTINGS) for c in pool])
    )
    if best is not None:
        assert best.confidence >= SETTINGS.min_confidence and not best.rejected


def test_recorded_hazards_are_rejected() -> None:
    radio = mk_track(
        "spotify", "s", title="Levels", artists=["Avicii"], mix="Radio Edit", duration_ms=199_906
    )
    pool = {c.video_id: c for c in recorded_pool("levels", radio)}

    def why(video_id: str, track: Track = radio) -> list[str]:
        s = score(track, pool[video_id], SETTINGS)
        assert s.rejected and s.confidence == 0.0
        return s.reasons

    # "Avicii - Levels | 8D AUDIO" by 8D EMPiRE has the radio edit's exact length.
    assert "8D audio" in why("Sq7HUaLYNJA")
    # "Levels" by "Avicii Cover Band": the artist key must match exactly, not as a prefix.
    assert {"artist mismatch", "cover version"} <= set(why("zF1HPpPBhrU"))
    assert "Extended Mix is not the Radio Edit" in why("4IgHnhsIdWM")

    dywc = mk_track(
        title="Don't You Worry Child",
        artists=["Swedish House Mafia", "John Martin"],
        mix="Extended Mix",
        duration_ms=403_000,
    )
    dywc_pool = {c.video_id: c for c in recorded_pool("dont_you_worry_child", dywc)}
    pitched = score(dywc, dywc_pool["n6biUPEGUEU"], SETTINGS)  # "(Extended Mix) (pitch -3)"
    assert pitched.rejected and "pitch-shifted" in pitched.reasons
    radio_edit = score(dywc, dywc_pool["vRqbSgp8w38"], SETTINGS)
    assert radio_edit.rejected and "Radio Edit is not the Extended Mix" in radio_edit.reasons

    grey = mk_track("spotify", "g", title="Grey", artists=["Kolsch"])
    grey_pool = {c.video_id: c for c in recorded_pool("grey", grey)}
    orchestral = score(grey, grey_pool["8JtFeUI81B4"], SETTINGS)  # Symphony of Unity, Kölsch
    assert orchestral.rejected and "acoustic or orchestral version" in orchestral.reasons
    mixed = score(grey, grey_pool["j5cR9hVKb2Q"], SETTINGS)  # "Grey (Mixed)"
    assert mixed.rejected and "DJ mix or compilation" in mixed.reasons

    motto = mk_track("spotify", "m", title="The Motto", artists=["Tiësto"], mix="Sped Up")
    motto_pool = {c.video_id: c for c in recorded_pool("the_motto", motto)}
    assert "not the sped up" in score(motto, motto_pool["tWIJFhZ69_U"], SETTINGS).reasons
    # A fan's sped-up upload agrees on everything but is not trusted without a duration.
    fan = score(motto, motto_pool["eZoLWfJRgVc"], SETTINGS)
    assert not fan.rejected and fan.confidence < SETTINGS.min_confidence


async def test_find_match_replays_recorded_searches(tmp_path: Path) -> None:
    track = mk_track(
        title="Hypnotized",
        artists=["Purple Disco Machine", "Sophie and the Giants"],
        mix="Extended Mix",
        isrc="AUDCB1701556",
        duration_ms=346_000,
    )
    client = ReplaySearch(search_table("hypnotized"))
    resolver, _ = await start_resolver(tmp_path, client)
    outcome = await resolver.find_match(track)
    # The ISRC search (songs only) already finds it, so nothing else is searched.
    assert client.calls == [('"AUDCB1701556"', "songs", 10)]
    assert outcome.best is not None and outcome.best.candidate.video_id == "BzL2nMQO3mM"
    assert "ISRC search hit" in outcome.best.reasons and outcome.best.confidence == 1.0


async def test_find_match_widens_the_search_step_by_step(tmp_path: Path) -> None:
    # No 2:30 Radio Edit exists: the songs of both queries, then their videos, are searched
    # before giving up.
    track = mk_track(title="Strobe", artists=["deadmau5"], mix="Radio Edit", duration_ms=150_000)
    client = ReplaySearch(search_table("strobe"))
    resolver, _ = await start_resolver(tmp_path, client)
    outcome = await resolver.find_match(track)
    assert outcome.best is None
    assert client.calls == [
        ("deadmau5 Strobe Radio Edit", "songs", 10),
        ("deadmau5 Strobe", "songs", 10),
        ("deadmau5 Strobe Radio Edit", "videos", 10),
        ("deadmau5 Strobe", "videos", 10),
    ]
    assert len(outcome.scores) == len({s.candidate.video_id for s in outcome.scores}) > 20

    client.calls.clear()
    resolver2, _ = await start_resolver(
        tmp_path / "novideo", client, settings={"include_videos": False}
    )
    await resolver2.find_match(track)
    assert [c[1] for c in client.calls] == ["songs", "songs"]


async def test_official_songs_of_every_query_come_before_plain_videos(tmp_path: Path) -> None:
    # The full query finds no song, only a fan upload that would pass; the looser query
    # finds the official song, which wins without any video search.
    fan: dict[str, Any] = {
        "resultType": "video",
        "videoId": "fanupload01",
        "videoType": UGC,
        "title": "CamelPhat & Elderbrook - Cola (Club Mix)",
        "artists": [{"name": "Deep House Uploads"}],
        "duration_seconds": 416,
    }
    official: dict[str, Any] = {
        "resultType": "song",
        "videoId": "officialso1",
        "videoType": ATV,
        "title": "Cola (Club Mix)",
        "artists": [{"name": "CamelPhat"}, {"name": "Elderbrook"}],
        "duration_seconds": 416,
    }
    track = mk_track(
        title="Cola", artists=["CamelPhat", "Elderbrook"], mix="Club Mix", duration_ms=416_000
    )
    assert best_match(track, candidates_from_results([fan], result_type="video"), SETTINGS)
    client = ReplaySearch(
        {
            ("CamelPhat Elderbrook Cola Club Mix", "videos"): [fan],
            ("CamelPhat Cola", "songs"): [official],
        }
    )
    resolver, _ = await start_resolver(tmp_path, client)
    outcome = await resolver.find_match(track)
    assert outcome.best is not None and outcome.best.candidate.video_id == "officialso1"
    assert client.calls == [
        ("CamelPhat Elderbrook Cola Club Mix", "songs", 10),
        ("CamelPhat Cola", "songs", 10),
    ]


# --------------------------------------------------------------------------------------
# Scoring rules (hand-written candidates)
# --------------------------------------------------------------------------------------


def test_exact_official_song_scores_full_confidence() -> None:
    s = score(COLA, cola_song(), SETTINGS)
    assert not s.rejected and s.confidence == 1.0
    assert {"artist agrees", "title agrees", "official song", "Topic channel"} <= set(s.reasons)
    assert s.duration_delta_s == 0.0


def test_duration_tolerance_is_a_hard_limit() -> None:
    near = score(COLA, cola_song(duration_s=226.9), SETTINGS)
    far = score(COLA, cola_song(duration_s=227.5), SETTINGS)
    assert not near.rejected and near.confidence < 1.0
    assert far.rejected and "duration 3:48 vs 3:44 (off by 4 s)" in far.reasons
    loose = YtMatchSettings(duration_tolerance_s=5.0)
    assert not score(COLA, cola_song(duration_s=227.5), loose).rejected


@pytest.mark.parametrize(
    ("candidate", "reason"),
    [
        # Not id="live": parametrize ids become keywords, and conftest skips "live" ones.
        pytest.param(cola_song("Cola (Live at Printworks)"), "live recording", id="live-take"),
        pytest.param(
            cola_song("Cola", album="Defected Live In Ibiza"), "live recording", id="live-album"
        ),
        pytest.param(cola_song("Cola (Cover)"), "cover version", id="cover"),
        pytest.param(
            cola_song("Cola", artists=["CamelPhat Tribute Band"]),
            "cover version",
            id="tribute-artist",
        ),
        pytest.param(cola_song("Cola (Karaoke Version)"), "karaoke", id="karaoke"),
        pytest.param(cola_song("Cola (Instrumental)"), "instrumental", id="instrumental"),
        pytest.param(cola_song("Cola (A Cappella)"), "acapella", id="acapella"),
        pytest.param(cola_song("Cola (Sped Up)"), "sped up", id="sped-up"),
        pytest.param(cola_song("Cola (slowed to perfection)"), "slowed", id="slowed"),
        pytest.param(cola_song("Cola (Slowed + Reverb)"), "reverb", id="reverb"),
        pytest.param(cola_song("Cola (Nightcore)"), "nightcore", id="nightcore"),
        pytest.param(
            video("CamelPhat & Elderbrook - Cola | 8D Audio", 224, channel="8D Tunes"),
            "8D audio",
            id="8d",
        ),
        pytest.param(
            video("CamelPhat & Elderbrook - Cola", 224, channel="8D EMPIRE"),
            "8D audio",
            id="8d-channel",
        ),
        pytest.param(cola_song("Cola (Bass Boosted)"), "bass boosted", id="bass-boosted"),
        pytest.param(cola_song("Cola (PAL Pitched)"), "pitch-shifted", id="pitched"),
        pytest.param(cola_song("Cola (432Hz)"), "pitch-shifted", id="432hz"),
        pytest.param(cola_song("Cola - Full Album"), "full album", id="full-album"),
        pytest.param(
            cola_song("Cola (Mixed)", album="Defected Ibiza (Mixed)"),
            "DJ mix or compilation",
            id="dj-mix",
        ),
        pytest.param(
            cola_song("Cola", album="Club Classics 10 Hour Loop"),
            "DJ mix or compilation",
            id="loop",
        ),
        pytest.param(
            video("REACTING to CamelPhat & Elderbrook - Cola", 224, channel="Reacts"),
            "reaction video",
            id="reaction",
        ),
        pytest.param(
            video(
                "How to make CamelPhat & Elderbrook - Cola (Ableton Tutorial)",
                224,
                channel="Producer",
            ),
            "tutorial or remake",
            id="tutorial",
        ),
        pytest.param(
            cola_song("Cola (Workout Remix 128 BPM)", artists=["Power Music Workout"]),
            "workout edit",
            id="workout",
        ),
        pytest.param(
            cola_song("Cola (Piano Version)"), "acoustic or orchestral version", id="piano"
        ),
        pytest.param(
            # Stylised Unicode letters fold to plain ones.
            video("𝘊𝘢𝘮𝘦𝘭𝘗𝘩𝘢𝘵 - 𝘊𝘰𝘭𝘢 | [𝙎𝙡𝙤𝙬𝙚𝙙 + 𝙍𝙚𝙫𝙚𝙧𝙗]", 224, channel="IVEXO"),
            "slowed",
            id="stylised-letters",
        ),
    ],
)
def test_unwanted_versions_are_rejected(candidate: Candidate, reason: str) -> None:
    s = score(COLA, candidate, SETTINGS)
    assert s.rejected and s.confidence == 0.0
    assert reason in s.reasons


def test_penalty_words_in_the_song_title_itself_are_fine() -> None:
    track = mk_track(title="Live Forever", artists=["Oasis"], duration_ms=276_000)
    assert not score(
        track, song("Live Forever", ["Oasis"], 276, album="Definitely Maybe"), SETTINGS
    ).rejected
    assert not score(
        track, song("Live Forever", ["Oasis"], 276, album="Live Forever"), SETTINGS
    ).rejected
    live = score(track, song("Live Forever (Live at Knebworth)", ["Oasis"], 276), SETTINGS)
    assert live.rejected and "live recording" in live.reasons
    live_album = score(
        track, song("Live Forever", ["Oasis"], 276, album="Familiar to Millions (Live)"), SETTINGS
    )
    assert live_album.rejected and "live recording" in live_album.reasons


def test_versions_the_track_asks_for_are_required() -> None:
    track = mk_track(title="Cola", artists=["CamelPhat"], mix="Instrumental", duration_ms=224_000)
    assert not score(track, cola_song("Cola (Instrumental)"), SETTINGS).rejected
    plain = score(track, cola_song("Cola"), SETTINGS)
    assert plain.rejected and "not the instrumental" in plain.reasons

    live = mk_track(
        "spotify",
        "l",
        title="Cola",
        artists=["CamelPhat"],
        mix="Live at Printworks",
        duration_ms=224_000,
    )
    assert not score(live, cola_song("Cola (Live at Printworks)"), SETTINGS).rejected
    studio = score(live, cola_song("Cola"), SETTINGS)
    assert studio.rejected and "not the live recording" in studio.reasons


def test_dj_mix_length_is_rejected_without_a_matching_track_length() -> None:
    long_one = cola_song("Cola", duration_s=3600)
    unknown = mk_track("spotify", "u", title="Cola", artists=["CamelPhat"])
    s = score(unknown, long_one, YtMatchSettings(allow_unknown_duration=True))
    assert s.rejected and "60:00 long: a DJ mix or compilation" in s.reasons
    # A 25-minute ambient piece may legitimately match a 25-minute candidate.
    epic = mk_track(title="Cola", artists=["CamelPhat"], duration_ms=1_500_000)
    assert not score(epic, cola_song("Cola", duration_s=1500), SETTINGS).rejected


def test_short_clips_need_a_reference_duration() -> None:
    unknown = mk_track("spotify", "u", title="Cola", artists=["CamelPhat"])
    s = score(
        unknown, cola_song("Cola", duration_s=30), YtMatchSettings(allow_unknown_duration=True)
    )
    assert s.rejected and "0:30 is too short for a full track" in s.reasons


# -- versions --------------------------------------------------------------------------


EXTENDED = mk_track(title="Opus", artists=["Eric Prydz"], mix="Extended Mix", duration_ms=543_000)


def test_extended_mix_versus_radio_edit_is_decided_by_duration() -> None:
    pool = [
        song("Opus (Radio Edit)", ["Eric Prydz"], 207, video_id="radio000001"),
        song("Opus", ["Eric Prydz"], 543, video_id="album000001"),
        song("Opus (Extended Mix)", ["Eric Prydz"], 544, video_id="extended001"),
    ]
    ranked = rank_matches(EXTENDED, pool, SETTINGS)
    # The labelled extended mix beats the plain title whose length proves it, and the
    # radio edit is never a stand-in.
    assert ids(ranked) == ["extended001", "album000001"]
    radio = mk_track(title="Opus", artists=["Eric Prydz"], mix="Radio Edit", duration_ms=207_000)
    assert ids(rank_matches(radio, pool, SETTINGS)) == ["radio000001"]


def test_conflicting_cuts_are_rejected_even_with_equal_durations() -> None:
    s = score(EXTENDED, song("Opus (Radio Edit)", ["Eric Prydz"], 543), SETTINGS)
    assert s.rejected and "Radio Edit is not the Extended Mix" in s.reasons


def test_unlabelled_cut_needs_duration_proof() -> None:
    plain = song("Opus", ["Eric Prydz"], 543)
    ok = score(EXTENDED, plain, SETTINGS)
    assert not ok.rejected and "version unverified: plain title for Extended Mix" in ok.reasons
    no_duration = EXTENDED.model_copy(update={"duration_ms": None})
    s = score(no_duration, plain, YtMatchSettings(allow_unknown_duration=True))
    assert s.rejected and "version not proven by duration" in s.reasons


def test_original_track_matches_an_edit_only_when_durations_prove_it() -> None:
    edit = song("Levels (Radio Edit)", ["Avicii"], 200)
    timed = mk_track("spotify", "t", title="Levels", artists=["Avicii"], duration_ms=199_906)
    assert not score(timed, edit, SETTINGS).rejected
    untimed = mk_track("spotify", "u", title="Levels", artists=["Avicii"])
    for settings in (SETTINGS, YtMatchSettings(allow_unknown_duration=True)):
        assert score(untimed, edit, settings).rejected


def test_remix_never_stands_in_for_the_original_or_another_remix() -> None:
    original = mk_track(title="Cola", artists=["CamelPhat", "Elderbrook"], duration_ms=327_000)
    remix = cola_song("Cola (ZHU Remix)", duration_s=327)
    s = score(original, remix, SETTINGS)
    assert s.rejected and "different version: ZHU Remix" in s.reasons

    zhu = mk_track(
        title="Cola",
        artists=["CamelPhat", "Elderbrook"],
        mix="ZHU Remix",
        remixers=["ZHU"],
        duration_ms=327_000,
    )
    assert not score(zhu, remix, SETTINGS).rejected
    plain = score(zhu, cola_song("Cola", duration_s=327), SETTINGS)
    assert plain.rejected and "not the ZHU Remix version" in plain.reasons
    other = score(zhu, cola_song("Cola (ARTBAT Remix)", duration_s=327), SETTINGS)
    assert other.rejected and "not the ZHU Remix version" in other.reasons


def test_named_versions_match_across_mix_and_remix_wording() -> None:
    track = mk_track(
        title="Hypnotized",
        artists=["Purple Disco Machine"],
        mix="Roosevelt Extended Remix",
        remixers=["Roosevelt"],
        duration_ms=319_000,
    )
    candidate = song(
        "Hypnotized (Roosevelt Extended Mix)",
        ["Purple Disco Machine", "Sophie and the Giants"],
        319,
    )
    s = score(track, candidate, SETTINGS)
    assert not s.rejected and s.confidence == 1.0


def test_similar_cuts_need_duration_proof() -> None:
    track = mk_track(title="Cola", artists=["CamelPhat"], mix="Extended Mix", duration_ms=416_000)
    club = cola_song("Cola (Club Mix)", duration_s=416)
    s = score(track, club, SETTINGS)
    assert not s.rejected and "similar version: Club Mix for Extended Mix" in s.reasons
    assert score(track, club.model_copy(update={"duration_s": 300}), SETTINGS).rejected


def test_original_mix_and_neutral_decorations_count_as_plain() -> None:
    track = mk_track(
        title="Insomnia", artists=["Faithless"], mix="Original Mix", duration_ms=526_000
    )
    for title in (
        "Insomnia",
        "Insomnia (Remastered 2009)",
        "Insomnia - 2015 Remaster",
        "Insomnia (Original Mix)",
    ):
        s = score(track, song(title, ["Faithless"], 526), SETTINGS)
        assert not s.rejected and s.confidence == 1.0, (title, s.reasons)


# -- artists and titles ----------------------------------------------------------------


def test_same_title_by_another_artist_is_rejected() -> None:
    s = score(COLA, song("Cola", ["Bitter Sweet Monday", "Jonathan Thomson"], 224), SETTINGS)
    assert s.rejected and "artist mismatch" in s.reasons


def test_featured_artists_are_tolerated() -> None:
    track = mk_track(title="Titanium", artists=["David Guetta", "Sia"], duration_ms=245_000)
    s = score(track, song("Titanium (feat. Sia)", ["David Guetta"], 245), SETTINGS)
    assert not s.rejected and s.confidence == 1.0
    # Only the featured artist on the track side agrees: still fine, a little less sure.
    sia = mk_track(title="Titanium", artists=["Someone Else", "Sia"], duration_ms=245_000)
    featured = score(sia, song("Titanium (feat. Sia)", ["David Guetta"], 245), SETTINGS)
    assert not featured.rejected and "a featured artist agrees" in featured.reasons
    assert SETTINGS.min_confidence <= featured.confidence < 1.0
    # The track's main artist credited only as the candidate's guest still agrees: any
    # track artist may agree with any candidate artist.
    guest = mk_track(title="Titanium", artists=["Sia"], duration_ms=245_000)
    s_guest = score(guest, song("Titanium (feat. Sia)", ["David Guetta"], 245), SETTINGS)
    assert not s_guest.rejected and "artist agrees" in s_guest.reasons
    # A track artist who appears nowhere on the candidate is no match at all.
    stranger = mk_track(title="Titanium", artists=["Someone Else"], duration_ms=245_000)
    s_stranger = score(stranger, song("Titanium (feat. Sia)", ["David Guetta"], 245), SETTINGS)
    assert s_stranger.rejected and "artist mismatch" in s_stranger.reasons


@pytest.mark.parametrize(
    ("track_artist", "candidate_artist"),
    [
        ("Beyonce", "Beyoncé"),
        ("Röyksopp", "ROYKSOPP"),
        ("Above & Beyond", "Above and Beyond"),
        ("The Chemical Brothers", "Chemical Brothers"),
        ("Tiësto", "TIËSTO"),
    ],
)
def test_artist_spelling_variants_agree(track_artist: str, candidate_artist: str) -> None:
    track = mk_track(title="Song", artists=[track_artist], duration_ms=200_000)
    s = score(track, song("Song", [candidate_artist], 200), SETTINGS)
    assert not s.rejected and "artist agrees" in s.reasons


def test_video_artists_come_from_the_title_or_topic_channel() -> None:
    label_upload = video(
        "Swedish House Mafia ft. John Martin - Don't You Worry Child (Extended Mix)",
        404,
        channel="Astralwerks Records",
    )
    track = mk_track(
        title="Don't You Worry Child",
        artists=["John Martin"],
        mix="Extended Mix",
        duration_ms=404_000,
    )
    assert not score(track, label_upload, SETTINGS).rejected
    topic = video("Cola", 224, channel="CamelPhat - Topic")
    assert "artist agrees" in score(COLA, topic, SETTINGS).reasons


def test_topic_channel_is_preferred() -> None:
    fan = video("CamelPhat - Cola", 224, channel="Deep House Uploads", video_id="fanupload01")
    topic = video("Cola", 224, channel="CamelPhat - Topic", video_id="topicvideo1")
    s_fan, s_topic = score(COLA, fan, SETTINGS), score(COLA, topic, SETTINGS)
    assert not s_fan.rejected and not s_topic.rejected
    assert s_topic.confidence > s_fan.confidence and "Topic channel" in s_topic.reasons
    assert ids(rank_matches(COLA, [fan, topic], SETTINGS)) == ["topicvideo1", "fanupload01"]
    official = video("Cola", 224, artists=["CamelPhat"], video_type=OMV, video_id="officialvid")
    assert s_fan.confidence < score(COLA, official, SETTINGS).confidence < s_topic.confidence


def test_titles_must_agree() -> None:
    track = mk_track(title="The Business", artists=["Tiësto"], duration_ms=164_000)
    part_two = score(
        track, song("The Business, Pt. II", ["Tiësto", "Ty Dolla $ign"], 164), SETTINGS
    )
    assert part_two.rejected and part_two.reasons[0].startswith("title mismatch")
    # Spelling variants of the same title are close enough.
    uk = mk_track(title="Hypnotised", artists=["Purple Disco Machine"], duration_ms=196_000)
    close = score(uk, song("Hypnotized", ["Purple Disco Machine"], 196), SETTINGS)
    assert not close.rejected and close.reasons[1].startswith("title similar")
    rock = mk_track(title="Rock and Roll", artists=["Led Zeppelin"], duration_ms=220_000)
    assert (
        "title agrees" in score(rock, song("Rock & Roll", ["Led Zeppelin"], 220), SETTINGS).reasons
    )


@pytest.mark.parametrize(
    ("track_title", "candidate_title"),
    [
        ("Opus Pt. 1", "Opus Pt. 2"),
        ("Opus, Pt. I", "Opus, Pt. II"),
        ("Opus Pt. II", "Opus Pt. III"),
        ("Opus (2)", "Opus (3)"),
        ("Opus", "Opus (2)"),
        ("Opus", "Opus 2"),
    ],
)
def test_numbered_parts_are_different_tracks(track_title: str, candidate_title: str) -> None:
    # A character apart, so similar enough as plain text, but never the same recording.
    track = mk_track(title=track_title, artists=["Eric Prydz"], duration_ms=200_000)
    s = score(track, song(candidate_title, ["Eric Prydz"], 200), SETTINGS)
    assert s.rejected and s.reasons[0].startswith("title mismatch"), s.reasons


@pytest.mark.parametrize(
    ("track_title", "candidate_title"),
    [
        ("Opus, Pt. II", "Opus (Part 2)"),
        ("Opus, Pt. II", "Opus - Part II"),
        ("Opus Vol. 3", "Opus Volume III"),
        ("Opus Part 07", "Opus Pt. 7"),
        ("Opus", "Opus (2015)"),  # a year is decoration
        ("I Remember", "I Remember"),  # a lone "I" is a word, not a numeral
    ],
)
def test_part_spellings_agree(track_title: str, candidate_title: str) -> None:
    track = mk_track(title=track_title, artists=["Eric Prydz"], duration_ms=200_000)
    s = score(track, song(candidate_title, ["Eric Prydz"], 200), SETTINGS)
    assert not s.rejected and "title agrees" in s.reasons, s.reasons


# -- unknown durations and ISRC --------------------------------------------------------

NO_DURATION = mk_track("spotify", "spotify:track:x", title="Cola", artists=["CamelPhat"])


def test_unknown_duration_accepts_only_exact_agreement_by_default() -> None:
    exact = score(NO_DURATION, cola_song(duration_s=224), SETTINGS)
    assert not exact.rejected and exact.confidence >= SETTINGS.min_confidence
    assert "duration unknown" in exact.reasons

    featured_only = mk_track("spotify", "f", title="Cola", artists=["Elderbrook Fan", "CamelPhat"])
    s = score(featured_only, cola_song(duration_s=224), SETTINGS)
    assert s.rejected and any(r.startswith("duration unknown and no ISRC hit") for r in s.reasons)

    similar_title = mk_track("spotify", "t", title="Colla", artists=["CamelPhat"])
    assert score(similar_title, cola_song(duration_s=224), SETTINGS).rejected

    # A plain upload that agrees on everything is not rejected, but not confident either.
    fan = video("CamelPhat - Cola", 224, channel="Deep House Uploads")
    s_fan = score(NO_DURATION, fan, SETTINGS)
    assert not s_fan.rejected and s_fan.confidence < SETTINGS.min_confidence
    assert best_match(NO_DURATION, [fan], SETTINGS) is None


def test_allow_unknown_duration_relaxes_the_exactness_rule() -> None:
    lenient = YtMatchSettings(allow_unknown_duration=True)
    featured_only = mk_track("spotify", "f", title="Cola", artists=["Elderbrook Fan", "CamelPhat"])
    s = score(featured_only, cola_song(duration_s=224), lenient)
    assert not s.rejected and s.confidence >= lenient.min_confidence


def test_isrc_hit_is_accepted_without_a_duration() -> None:
    track = mk_track(
        "spotify",
        "i",
        title="Hypnotized",
        artists=["Purple Disco Machine"],
        mix="Extended Mix",
        isrc="AUDCB1701556",
    )
    plain_hit = song(
        "Hypnotized", ["Purple Disco Machine", "Sophie and the Giants"], 347, isrc_hit=True
    )
    s = score(track, plain_hit, SETTINGS)
    assert not s.rejected and "ISRC search hit" in s.reasons
    assert s.confidence >= SETTINGS.min_confidence
    # The same row without the ISRC hit cannot prove the unlabelled cut.
    assert score(track, plain_hit.model_copy(update={"from_isrc_query": False}), SETTINGS).rejected
    # An ISRC row by somebody else is still rejected.
    junk = song("Raga of Revenge", ["Anirudh"], 132, isrc_hit=True)
    assert score(track, junk, SETTINGS).rejected


# -- ranking ---------------------------------------------------------------------------


def test_best_match_ties_are_deterministic() -> None:
    # Equal confidence (both capped at 1.0): songs before videos.
    hit_video = video(
        "Cola", 224, channel="CamelPhat - Topic", video_id="topicvideo1", isrc_hit=True
    )
    exact_song = cola_song(video_id="exactsong01")
    assert (
        score(COLA, hit_video, SETTINGS).confidence
        == score(COLA, exact_song, SETTINGS).confidence
        == 1.0
    )
    assert (
        ids(rank_matches(COLA, [hit_video, exact_song], SETTINGS))
        == ["topicvideo1", "exactsong01"][::-1]
    )
    # Then the smaller duration difference.
    off_by_one = cola_song(duration_s=225, video_id="offbyone001", isrc_hit=True)
    exact_hit = cola_song(duration_s=224, video_id="exacthit001", isrc_hit=True)
    assert ids(rank_matches(COLA, [off_by_one, exact_hit], SETTINGS)) == [
        "exacthit001",
        "offbyone001",
    ]
    # Then search order.
    twins = [cola_song(video_id="firsttwin01"), cola_song(video_id="secondtwin1")]
    assert ids(rank_matches(COLA, twins, SETTINGS)) == ["firsttwin01", "secondtwin1"]
    assert ids(rank_matches(COLA, twins[::-1], SETTINGS)) == ["secondtwin1", "firsttwin01"]
    best = best_match(COLA, [*twins, hit_video], SETTINGS)
    assert best is not None and best.candidate.video_id == "firsttwin01"


def test_best_match_honours_min_confidence() -> None:
    fan = video("CamelPhat - Cola", 225, channel="Deep House Uploads")
    s = score(COLA, fan, SETTINGS)
    assert not s.rejected
    assert best_match(COLA, [fan], YtMatchSettings(min_confidence=s.confidence)) is not None
    assert best_match(COLA, [fan], YtMatchSettings(min_confidence=s.confidence + 0.01)) is None
    assert best_match(COLA, [], SETTINGS) is None


def test_describe_miss() -> None:
    assert describe_miss([]) == "no YouTube Music results"
    fan = video("CamelPhat - Cola", 225, channel="Deep House Uploads")
    note = describe_miss([score(COLA, fan, SETTINGS)])
    assert (
        note.startswith("no confident YouTube match (best 0.")
        and "Deep House Uploads - CamelPhat - Cola" in note
    )
    rejected = [score(COLA, cola_song("Cola (Nightcore)"), SETTINGS)]
    assert describe_miss(rejected) == (
        "no confident YouTube match (1 candidates rejected; first: "
        "CamelPhat, Elderbrook - Cola (Nightcore): nightcore)"
    )


# --------------------------------------------------------------------------------------
# Resolver
# --------------------------------------------------------------------------------------

CLUB_MIX = mk_track(
    title="Cola", artists=["CamelPhat", "Elderbrook"], mix="Club Mix", duration_ms=416_000
)
SPOTIFY_COLA = mk_track("spotify", "spotify:track:cola", title="Cola", artists=["CamelPhat"])


async def test_handles(tmp_path: Path) -> None:
    resolver = YtMatchResolver(search_client=ReplaySearch())
    assert resolver.handles(mk_track("spotify", "s", title="T"))
    assert resolver.handles(mk_track("beatport", "b", title="T"))
    # YouTube tracks: only as a fallback (another upload when the video is gone).
    youtube = mk_track("youtube", "dQw4w9WgXcQ", title="T")
    assert resolver.handles(youtube) and resolver.is_fallback(youtube)
    assert not resolver.is_fallback(mk_track("spotify", "s", title="T"))
    assert not resolver.handles(mk_track("local", "l", title="T"))
    off, _ = await start_resolver(
        tmp_path / "off", ReplaySearch(), settings={"youtube_fallback": False}
    )
    assert not off.handles(youtube)
    only_beatport, _ = await start_resolver(
        tmp_path, ReplaySearch(), settings={"providers": ["beatport"]}
    )
    assert only_beatport.handles(mk_track("beatport", "b", title="T"))
    assert not only_beatport.handles(mk_track("spotify", "s", title="T"))
    # youtube_fallback, not providers, decides for YouTube tracks.
    assert only_beatport.handles(mk_track("youtube", "y", title="T"))


async def test_settings_are_validated(tmp_path: Path) -> None:
    resolver, _ = await start_resolver(
        tmp_path,
        ReplaySearch(),
        settings={"min_confidence": 0.9, "download": {"format": "bestaudio"}},
    )
    assert resolver.settings.min_confidence == 0.9
    assert resolver.settings.download.format == "bestaudio"
    default, _ = await start_resolver(tmp_path / "d", ReplaySearch(), settings=None)
    assert default.settings == YtMatchSettings()
    with pytest.raises(ValueError, match="extra"):
        await start_resolver(tmp_path / "x", ReplaySearch(), settings={"min_confidense": 0.9})
    with pytest.raises(ValueError):
        YtMatchSettings(min_confidence=1.5)
    assert YtMatchResolver.config_model is YtMatchSettings and YtMatchResolver.id == "ytmatch"
    # ytmusicapi refuses other languages on every search: rejected up front instead.
    assert YtMatchSettings(language="nl").language == "nl"
    with pytest.raises(ValueError, match="unsupported language 'en-US'"):
        await start_resolver(tmp_path / "l", ReplaySearch(), settings={"language": "en-US"})


async def test_resolve_never_serves(tmp_path: Path) -> None:
    resolver, _ = await start_resolver(
        tmp_path, ReplaySearch(), cache=FakeAudioCache(tmp_path / "c")
    )
    assert await resolver.resolve(CLUB_MIX) is None


async def test_prepare_downloads_stores_and_links(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    client = ReplaySearch(search_table("cola"))
    downloader = FakeDownloader(durations={"zWewruOuOHo": 416.2})
    resolver, ctx = await start_resolver(tmp_path, client, cache=cache, downloader=downloader)

    await resolver.prepare(CLUB_MIX)

    assert client.calls == [("CamelPhat Elderbrook Cola Club Mix", "songs", 10)]
    [(video_id, out_dir, options)] = downloader.calls
    assert video_id == "zWewruOuOHo" and options == YtDlpSettings()
    # yt-dlp's own cache (player code, solved challenges) lives in the resolver's data dir.
    assert downloader.cache_dirs == [ctx.data_dir / "yt-dlp-cache"]
    # Downloaded into a fresh work dir, which is removed afterwards.
    assert cache.issued == [out_dir] and not out_dir.exists() and cache.leftovers() == []
    [(ref, source, via, confidence)] = cache.stored
    assert (ref, source, via, confidence) == (
        "youtube:zWewruOuOHo",
        "ytdlp:zWewruOuOHo:140",
        "ytmatch",
        1.0,
    )
    sha, link_via, link_confidence = cache.links[CLUB_MIX.ref]
    assert sha == cache.links["youtube:zWewruOuOHo"][0] and link_via == "ytmatch"
    assert link_confidence == 1.0
    assert await cache.lookup(CLUB_MIX.ref) is not None

    [record] = journal(ctx)
    assert record["decision"] == "downloaded" and record["ref"] == CLUB_MIX.ref
    assert record["video_id"] == "zWewruOuOHo" and record["confidence"] == 1.0
    assert "version agrees (Club Mix)" in record["reasons"] and record["sha256"] == sha
    assert record["time"] == ctx.clock.time() and record["track"]["duration_s"] == 416.0

    # Already cached: nothing is searched again.
    await resolver.prepare(CLUB_MIX)
    assert len(client.calls) == 1 and len(downloader.calls) == 1


async def test_prepare_links_an_already_cached_youtube_video(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    seed = tmp_path / "seed.m4a"
    seed.write_bytes(b"audio of o5PVzsGRbm8")
    cached = await cache.store(
        "youtube:o5PVzsGRbm8", seed, ext="m4a", source="ytdlp:o5PVzsGRbm8:140", via="ytdlp"
    )
    downloader = FakeDownloader()
    resolver, ctx = await start_resolver(
        tmp_path, ReplaySearch(search_table("cola")), cache=cache, downloader=downloader
    )

    await resolver.prepare(SPOTIFY_COLA)

    assert downloader.calls == []
    sha, via, confidence = cache.links[SPOTIFY_COLA.ref]
    assert (sha, via) == (cached.sha256, "ytmatch")
    expected = best_match(SPOTIFY_COLA, recorded_pool("cola", SPOTIFY_COLA), SETTINGS)
    assert expected is not None and confidence == expected.confidence < 1.0
    [record] = journal(ctx)
    assert record["decision"] == "linked" and record["video_id"] == "o5PVzsGRbm8"


async def test_negative_result_is_remembered_and_expires(tmp_path: Path) -> None:
    clock = FakeClock()
    cache = FakeAudioCache(tmp_path / "cache")
    client = ReplaySearch(search_table("the_motto"))
    sped_up = mk_track(
        "spotify", "spotify:track:f", title="The Motto", artists=["Tiësto"], mix="Sped Up"
    )
    data_dir = tmp_path / "state"
    downloader = FakeDownloader()
    resolver, ctx = await start_resolver(
        tmp_path, client, cache=cache, clock=clock, data_dir=data_dir, downloader=downloader
    )

    with pytest.raises(NotAcquirable) as first:
        await resolver.prepare(sped_up)
    note = str(first.value)
    assert note.startswith("no confident YouTube match (best 0.")
    searches = len(client.calls)
    assert searches == 4

    with pytest.raises(NotAcquirable, match="no confident YouTube match") as second:
        await resolver.prepare(sped_up)
    assert str(second.value) == note and len(client.calls) == searches

    # Persisted atomically: a fresh resolver (a hub restart) remembers it too.
    stored = json.loads((data_dir / "negative.json").read_text(encoding="utf-8"))
    assert stored["entries"][sped_up.ref]["note"] == note
    assert [p.name for p in data_dir.iterdir() if p.name.endswith(".tmp")] == []
    restarted, _ = await start_resolver(
        tmp_path, client, cache=cache, clock=clock, data_dir=data_dir, downloader=downloader
    )
    with pytest.raises(NotAcquirable):
        await restarted.prepare(sped_up)
    assert len(client.calls) == searches

    # The track changed (it gained a duration): searched again at once. No upload is 2:00
    # long, so it is a miss again, which replaces the remembered one.
    timed = sped_up.model_copy(update={"duration_ms": 120_000})
    with pytest.raises(NotAcquirable):
        await restarted.prepare(timed)
    assert len(client.calls) == searches * 2
    stored = json.loads((data_dir / "negative.json").read_text(encoding="utf-8"))
    assert list(stored["entries"]) == [sped_up.ref]

    # The entry expires after negative_ttl_s.
    clock.advance(SETTINGS.negative_ttl_s - 1)
    with pytest.raises(NotAcquirable):
        await restarted.prepare(timed)
    assert len(client.calls) == searches * 2
    clock.advance(2)
    with pytest.raises(NotAcquirable):
        await restarted.prepare(timed)
    assert len(client.calls) == searches * 3

    assert downloader.calls == []
    decisions = [r["decision"] for r in journal(ctx)]
    assert decisions == ["no_match", "no_match", "no_match"]


async def test_negative_cache_can_be_disabled(tmp_path: Path) -> None:
    client = ReplaySearch()
    resolver, ctx = await start_resolver(
        tmp_path, client, cache=FakeAudioCache(tmp_path / "c"), settings={"negative_ttl_s": 0}
    )
    for _ in range(2):
        with pytest.raises(NotAcquirable, match="no YouTube Music results"):
            await resolver.prepare(SPOTIFY_COLA)
    assert len(client.calls) == 4
    assert not (ctx.data_dir / "negative.json").exists()


async def test_corrupt_negative_cache_is_ignored(tmp_path: Path) -> None:
    data_dir = tmp_path / "state"
    data_dir.mkdir()
    (data_dir / "negative.json").write_text("{not json", encoding="utf-8")
    client = ReplaySearch(search_table("cola"))
    resolver, _ = await start_resolver(
        tmp_path,
        client,
        cache=FakeAudioCache(tmp_path / "c"),
        data_dir=data_dir,
        downloader=FakeDownloader(),
    )
    await resolver.prepare(SPOTIFY_COLA)
    assert client.calls


async def test_search_timeout_is_a_transient_failure(tmp_path: Path) -> None:
    client = ReplaySearch(search_table("cola"))
    seen: list[float | None] = []

    async def slow_runner(
        fn: Callable[..., Any], /, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        seen.append(timeout)
        raise TimeoutError

    resolver, ctx = await start_resolver(
        tmp_path, client, cache=FakeAudioCache(tmp_path / "c"), runner=slow_runner
    )
    with pytest.raises(AcquisitionFailed, match="timed out after 20 s"):
        await resolver.prepare(SPOTIFY_COLA)
    assert seen == [YtMatchResolver.search_timeout_s]
    # Not remembered as a miss: the next attempt searches again.
    assert not (ctx.data_dir / "negative.json").exists()
    with pytest.raises(AcquisitionFailed):
        await resolver.prepare(SPOTIFY_COLA)
    assert len(seen) == 2


async def test_real_runner_timeout_abandons_a_hung_search(tmp_path: Path) -> None:
    class Hung(ReplaySearch):
        def search(self, query: str, filter: str, limit: int) -> list[Any]:
            import time

            time.sleep(0.5)
            return []

    resolver, _ = await start_resolver(tmp_path, Hung(), cache=FakeAudioCache(tmp_path / "c"))
    resolver.search_timeout_s = 0.05  # type: ignore[misc]
    with pytest.raises(AcquisitionFailed, match="timed out"):
        await resolver.prepare(SPOTIFY_COLA)


async def test_search_error_is_a_transient_failure(tmp_path: Path) -> None:
    client = ReplaySearch(error=ConnectionError("network unreachable"))
    resolver, ctx = await start_resolver(tmp_path, client, cache=FakeAudioCache(tmp_path / "c"))
    with pytest.raises(
        AcquisitionFailed, match="search failed: ConnectionError: network unreachable"
    ):
        await resolver.prepare(SPOTIFY_COLA)
    assert not (ctx.data_dir / "negative.json").exists()
    assert journal(ctx) == []


async def test_unavailable_video_falls_back_to_the_next_confident_match(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    club_edit = mk_track(title="Strobe", artists=["deadmau5"], mix="Club Edit", duration_ms=382_000)
    downloader = FakeDownloader(errors={"fi6-6hPM7XA": NotAcquirable("video unavailable")})
    resolver, ctx = await start_resolver(
        tmp_path, ReplaySearch(search_table("strobe")), cache=cache, downloader=downloader
    )

    await resolver.prepare(club_edit)

    assert [c[0] for c in downloader.calls] == ["fi6-6hPM7XA", "DOFB_M2C4_8"]
    assert cache.stored[0][0] == "youtube:DOFB_M2C4_8"
    assert [r["decision"] for r in journal(ctx)] == ["unavailable", "downloaded"]
    assert len(cache.issued) == 2 and cache.leftovers() == []


async def test_all_matches_unavailable_is_remembered(tmp_path: Path) -> None:
    gone = NotAcquirable("video unavailable")
    downloader = FakeDownloader(errors={"zWewruOuOHo": gone})
    client = ReplaySearch(search_table("cola"))
    resolver, _ = await start_resolver(
        tmp_path, client, cache=FakeAudioCache(tmp_path / "c"), downloader=downloader
    )
    with pytest.raises(
        NotAcquirable, match=r"YouTube match unavailable \(zWewruOuOHo: video unavailable\)"
    ):
        await resolver.prepare(CLUB_MIX)
    with pytest.raises(NotAcquirable, match="YouTube match unavailable"):
        await resolver.prepare(CLUB_MIX)
    assert len(downloader.calls) == 1 and len(client.calls) == 1


async def test_transient_download_failure_propagates(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    downloader = FakeDownloader(
        errors={"zWewruOuOHo": AcquisitionFailed("HTTP 429", retry_after=60)}
    )
    resolver, ctx = await start_resolver(
        tmp_path, ReplaySearch(search_table("cola")), cache=cache, downloader=downloader
    )
    with pytest.raises(AcquisitionFailed) as info:
        await resolver.prepare(CLUB_MIX)
    assert info.value.retry_after == 60
    assert cache.stored == [] and len(cache.issued) == 1 and cache.leftovers() == []
    assert not (ctx.data_dir / "negative.json").exists()


async def test_unexpected_download_error_is_transient(tmp_path: Path) -> None:
    # e.g. download_youtube_audio still being a stub.
    downloader = FakeDownloader(errors={"zWewruOuOHo": NotImplementedError()})
    resolver, _ = await start_resolver(
        tmp_path,
        ReplaySearch(search_table("cola")),
        cache=FakeAudioCache(tmp_path / "c"),
        downloader=downloader,
    )
    with pytest.raises(
        AcquisitionFailed, match="download of zWewruOuOHo failed: NotImplementedError"
    ):
        await resolver.prepare(CLUB_MIX)


async def test_downloaded_audio_of_the_wrong_length_is_discarded(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    downloader = FakeDownloader(durations={"zWewruOuOHo": 224.0})
    resolver, _ = await start_resolver(
        tmp_path, ReplaySearch(search_table("cola")), cache=cache, downloader=downloader
    )
    with pytest.raises(NotAcquirable, match="downloaded audio is 3:44, expected 6:56"):
        await resolver.prepare(CLUB_MIX)
    assert cache.stored == [] and len(cache.issued) == 1 and cache.leftovers() == []


async def test_force_ipv4_also_applies_to_downloads(tmp_path: Path) -> None:
    downloader = FakeDownloader()
    resolver, _ = await start_resolver(
        tmp_path,
        ReplaySearch(search_table("cola")),
        cache=FakeAudioCache(tmp_path / "c"),
        downloader=downloader,
        settings={"force_ipv4": True, "download": {"timeout_s": 60}},
    )
    await resolver.prepare(CLUB_MIX)
    [(_, _, options)] = downloader.calls
    assert options.force_ipv4 is True and options.timeout_s == 60


async def test_default_downloader_is_the_ytdlp_module_function(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeDownloader()
    monkeypatch.setattr(ytmatch.ytdlp, "download_youtube_audio", fake)
    ctx = make_resolver_context("ytmatch", HubConfig().resolve, tmp_path / "state")
    ctx = dataclasses.replace(ctx, audio_cache=FakeAudioCache(tmp_path / "c"))
    resolver = YtMatchResolver(search_client=ReplaySearch(search_table("cola")))
    await resolver.start(ctx)
    await resolver.prepare(CLUB_MIX)
    assert [c[0] for c in fake.calls] == ["zWewruOuOHo"]


async def test_prepare_is_single_flight_per_track(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    client = ReplaySearch(search_table("cola"))
    downloader = FakeDownloader(delay_s=0.05)
    resolver, _ = await start_resolver(tmp_path, client, cache=cache, downloader=downloader)
    await asyncio.gather(
        resolver.prepare(CLUB_MIX), resolver.prepare(CLUB_MIX), resolver.prepare(SPOTIFY_COLA)
    )
    # One download per track. The two tracks run concurrently, so in no particular order.
    assert sorted(c[0] for c in downloader.calls) == ["o5PVzsGRbm8", "zWewruOuOHo"]
    assert len(cache.stored) == 2
    assert resolver._flights._locks == {} and resolver._videos._locks == {}  # none left behind


async def test_tracks_matching_one_video_share_one_download(tmp_path: Path) -> None:
    # The same recording discovered through Beatport and Spotify.
    cache = FakeAudioCache(tmp_path / "cache")
    downloader = FakeDownloader(delay_s=0.05)
    resolver, ctx = await start_resolver(
        tmp_path, ReplaySearch(search_table("cola")), cache=cache, downloader=downloader
    )
    spotify_copy = CLUB_MIX.model_copy(update={"provider": "spotify", "key": "spotify:track:club"})

    await asyncio.gather(resolver.prepare(CLUB_MIX), resolver.prepare(spotify_copy))

    assert [c[0] for c in downloader.calls] == ["zWewruOuOHo"]
    shared = cache.links["youtube:zWewruOuOHo"][0]
    assert cache.links[CLUB_MIX.ref][0] == cache.links[spotify_copy.ref][0] == shared
    assert sorted(r["decision"] for r in journal(ctx)) == ["downloaded", "linked"]
    assert resolver._videos._locks == {}


async def test_cached_video_evicted_while_linking_is_downloaded_again(tmp_path: Path) -> None:
    class EvictingCache(FakeAudioCache):
        """gc removes the cached video between info() and the first link()."""

        evicted = False

        async def link(
            self, track_ref: str, sha256: str, *, via: str, confidence: float = 1.0
        ) -> None:
            if not self.evicted:
                self.evicted = True
                self.files.pop(sha256)
            await super().link(track_ref, sha256, via=via, confidence=confidence)

    cache = EvictingCache(tmp_path / "cache")
    seed = tmp_path / "seed.m4a"
    seed.write_bytes(b"audio of o5PVzsGRbm8")
    old = await cache.store(
        "youtube:o5PVzsGRbm8", seed, ext="m4a", source="ytdlp:o5PVzsGRbm8:140", via="ytdlp"
    )
    downloader = FakeDownloader()
    resolver, ctx = await start_resolver(
        tmp_path, ReplaySearch(search_table("cola")), cache=cache, downloader=downloader
    )

    await resolver.prepare(SPOTIFY_COLA)

    assert [c[0] for c in downloader.calls] == ["o5PVzsGRbm8"]
    sha, via, _ = cache.links[SPOTIFY_COLA.ref]
    assert sha != old.sha256 and sha == cache.links["youtube:o5PVzsGRbm8"][0] and via == "ytmatch"
    assert [r["decision"] for r in journal(ctx)] == ["downloaded"]


async def test_prepare_with_the_real_audio_cache(tmp_path: Path) -> None:
    """End to end with hub.resolve.audio_cache (real database, real audio verification):
    the video is stored once, both matched refs resolve to it, the work dir is removed."""
    tone = AUDIO_FIXTURES / "tone.m4a"
    out_dirs: list[Path] = []

    async def copy_tone(
        video_id: str,
        out_dir: Path,
        *,
        settings: YtDlpSettings,
        run_sync: Any,
        log: Any,
        cache_dir: Path | None = None,
    ) -> AcquiredFile:
        # Like download_youtube_audio: the file lands in a fresh subdirectory of out_dir.
        out_dirs.append(out_dir)
        job = out_dir / f"{video_id}-job"
        job.mkdir()
        path = job / f"{video_id}.m4a"
        await asyncio.to_thread(shutil.copyfile, tone, path)
        return AcquiredFile(
            path=path,
            ext="m4a",
            size=path.stat().st_size,
            duration_s=None,
            format_id="140",
            codec="mp4a.40.2",
            abr_kbps=None,
            transcoded=False,
        )

    clock = FakeClock()
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    cache = AudioCache(db, tmp_path / "audio", clock, auto_gc=False)
    await cache.start()
    try:
        resolver, ctx = await start_resolver(
            tmp_path,
            ReplaySearch(search_table("cola")),
            cache=cache,
            downloader=copy_tone,
            clock=clock,
        )
        spotify_copy = CLUB_MIX.model_copy(
            update={"provider": "spotify", "key": "spotify:track:club"}
        )
        await resolver.prepare(CLUB_MIX)
        await resolver.prepare(spotify_copy)

        size = tone.stat().st_size
        for ref in (CLUB_MIX.ref, spotify_copy.ref, "youtube:zWewruOuOHo"):
            source = await cache.lookup(ref)
            assert source is not None and (source.size, source.ext) == (size, "m4a"), ref
        info = await cache.info(CLUB_MIX.ref)
        assert info is not None and info.source == "ytdlp:zWewruOuOHo:140"
        assert cache.stats()["files"] == 1
        # The work dir work_dir() handed out is gone, not only what was put in it.
        [out_dir] = out_dirs
        assert out_dir.parent == tmp_path / "audio" / ".work" and not out_dir.exists()
        assert list(out_dir.parent.iterdir()) == []
        assert [r["decision"] for r in journal(ctx)] == ["downloaded", "linked"]
    finally:
        await cache.close()
        await db.close()


def test_work_dir_removal_retries_a_briefly_locked_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "w-1"
    (work / "job").mkdir(parents=True)
    (work / "job" / "x.m4a").write_bytes(b"x")
    real_rmtree = shutil.rmtree
    calls: list[Path] = []

    def scanned_once(path: Path, ignore_errors: bool = False) -> None:
        calls.append(path)
        if len(calls) > 1:  # the first attempt finds the file held open: nothing removed
            real_rmtree(path, ignore_errors=ignore_errors)

    monkeypatch.setattr(ytmatch.shutil, "rmtree", scanned_once)
    ytmatch._remove_tree(work)
    assert len(calls) == 2 and not work.exists()


def test_negative_cache_write_retries_a_briefly_locked_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "negative.json"
    target.write_text("old", encoding="utf-8")
    real_replace = os.replace
    failures = [PermissionError(13, "in use"), PermissionError(13, "in use")]

    def locked_twice(src: Any, dst: Any) -> None:
        if failures:
            raise failures.pop()
        real_replace(src, dst)

    monkeypatch.setattr(ytmatch.os, "replace", locked_twice)
    ytmatch._write_atomic(target, "new")
    assert target.read_text(encoding="utf-8") == "new" and failures == []
    assert [p.name for p in tmp_path.iterdir()] == ["negative.json"]


async def test_work_dir_failure_is_transient(tmp_path: Path) -> None:
    class FullDisk(FakeAudioCache):
        def work_dir(self) -> Path:
            raise OSError(28, "No space left on device")

    downloader = FakeDownloader()
    resolver, ctx = await start_resolver(
        tmp_path,
        ReplaySearch(search_table("cola")),
        cache=FullDisk(tmp_path / "c"),
        downloader=downloader,
    )
    with pytest.raises(AcquisitionFailed, match="cannot create a work directory"):
        await resolver.prepare(CLUB_MIX)
    assert downloader.calls == [] and not (ctx.data_dir / "negative.json").exists()


async def test_prepare_refuses_what_it_cannot_do(tmp_path: Path) -> None:
    client = ReplaySearch(search_table("cola"))
    no_cache, _ = await start_resolver(tmp_path, client)
    with pytest.raises(NotAcquirable, match="no audio cache"):
        await no_cache.prepare(CLUB_MIX)
    resolver, _ = await start_resolver(
        tmp_path / "r",
        client,
        cache=FakeAudioCache(tmp_path / "c"),
        settings={"youtube_fallback": False},
    )
    with pytest.raises(NotAcquirable, match="does not match youtube tracks"):
        await resolver.prepare(
            mk_track("youtube", "dQw4w9WgXcQ", title="Cola", artists=["CamelPhat"])
        )
    with pytest.raises(NotAcquirable, match="no title and artist"):
        await resolver.prepare(mk_track("spotify", "s", title="Cola", artists=[]))
    assert client.calls == []


async def test_prepare_skips_tracks_already_in_the_cache(tmp_path: Path) -> None:
    cache = FakeAudioCache(tmp_path / "cache")
    seed = tmp_path / "seed.m4a"
    seed.write_bytes(b"owned")
    await cache.store(CLUB_MIX.ref, seed, ext="m4a", source="command:x", via="command")
    client = ReplaySearch(search_table("cola"))
    resolver, _ = await start_resolver(tmp_path, client, cache=cache)
    await resolver.prepare(CLUB_MIX)
    assert client.calls == []


async def test_stop_closes_only_its_own_client(tmp_path: Path) -> None:
    injected = ReplaySearch()
    resolver, _ = await start_resolver(tmp_path, injected)
    await resolver.stop()
    assert injected.closed is False

    own, _ = await start_resolver(tmp_path / "own", None)
    created = own._get_client()
    assert isinstance(created, YtMusicSearchClient)
    await own.stop()


# --------------------------------------------------------------------------------------
# The ytmusicapi client (no network)
# --------------------------------------------------------------------------------------


class _FakeYTMusic:
    def __init__(self, language: str, session: Any, results: list[Any] | Exception) -> None:
        self.language = language
        self.session = session
        self.results = results
        self.calls: list[tuple[str, str | None, int]] = []

    def search(self, query: str, filter: str | None = None, limit: int = 20) -> list[Any]:
        self.calls.append((query, filter, limit))
        if isinstance(self.results, Exception):
            raise self.results
        return self.results


def test_search_client_builds_ytmusic_lazily(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[_FakeYTMusic] = []
    outcomes: list[list[Any] | Exception] = [RuntimeError("visitor id"), [{"videoId": "x"}]]

    def fake_create(language: str, session: Any) -> _FakeYTMusic:
        client = _FakeYTMusic(language, session, outcomes[len(created)])
        created.append(client)
        return client

    monkeypatch.setattr(ytmatch, "create_ytmusic", fake_create)
    client = YtMusicSearchClient(language="nl", timeout_s=7.0, force_ipv4=True)
    assert created == []
    with pytest.raises(RuntimeError):
        client.search("CamelPhat Cola", "songs", 10)
    # A failed request resets the client; the next search starts over.
    assert client.search("CamelPhat Cola", "videos", 5) == [{"videoId": "x"}]
    assert [c.calls for c in created] == [
        [("CamelPhat Cola", "songs", 10)],
        [("CamelPhat Cola", "videos", 5)],
    ]
    assert created[1].language == "nl"
    session = created[1].session
    assert session.default_timeout == (5.0, 7.0)
    adapter = session.get_adapter("https://music.youtube.com/")
    assert adapter.poolmanager.connection_pool_kw["source_address"] == ("0.0.0.0", 0)
    assert client.search("again", "songs", 1) == [{"videoId": "x"}] and len(created) == 2
    client.close()


def test_search_client_rejects_non_list_results(monkeypatch: pytest.MonkeyPatch) -> None:
    not_a_list: Any = {"not": "a list"}
    monkeypatch.setattr(
        ytmatch,
        "create_ytmusic",
        lambda language, session: _FakeYTMusic(language, session, not_a_list),
    )
    with pytest.raises(TypeError):
        YtMusicSearchClient(language="en", timeout_s=5.0).search("q", "songs", 1)


def test_session_without_force_ipv4_keeps_default_adapters() -> None:
    session: Any = ytmatch.make_session(timeout_s=3.0, force_ipv4=False)
    adapter = session.get_adapter("https://music.youtube.com/")
    assert "source_address" not in adapter.poolmanager.connection_pool_kw
    assert session.default_timeout == (3.0, 3.0)
    session.close()


def test_session_fills_in_a_default_timeout() -> None:
    from requests.adapters import HTTPAdapter
    from requests.models import Response

    class Recording(HTTPAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.timeouts: list[Any] = []

        def send(self, request: Any, **kwargs: Any) -> Response:  # type: ignore[override]
            self.timeouts.append(kwargs.get("timeout"))
            response = Response()
            response.status_code = 200
            response.request = request
            response._content = b"{}"
            return response

    session = ytmatch.make_session(timeout_s=9.0, force_ipv4=True)
    recording = Recording()
    session.mount("https://", recording)
    session.post("https://music.youtube.com/youtubei/v1/search", json={})
    session.get("https://music.youtube.com/", timeout=1.5)
    assert recording.timeouts == [(5.0, 9.0), 1.5]
    session.close()


def test_ytmusic_construction_keeps_the_process_locale(monkeypatch: pytest.MonkeyPatch) -> None:
    before = locale.setlocale(locale.LC_ALL)

    def meddling_create(language: str, session: Any) -> _FakeYTMusic:
        locale.setlocale(locale.LC_ALL, "C")
        return _FakeYTMusic(language, session, [])

    monkeypatch.setattr(ytmatch, "create_ytmusic", meddling_create)
    try:
        YtMusicSearchClient(language="en", timeout_s=5.0).search("q", "songs", 1)
        assert locale.setlocale(locale.LC_ALL) == before
    finally:
        locale.setlocale(locale.LC_ALL, before)


# --------------------------------------------------------------------------------------
# Live
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_search_and_score(tmp_path: Path) -> None:
    """Real YouTube Music search and scoring for a well-known track; nothing is downloaded."""
    track = mk_track(
        title="Hypnotized",
        artists=["Purple Disco Machine", "Sophie and the Giants"],
        mix="Extended Mix",
        isrc="AUDCB1701556",
        duration_ms=346_000,
    )
    resolver, _ = await start_resolver(tmp_path, None)
    try:
        outcome = await resolver.find_match(track)
    finally:
        await resolver.stop()
    best = outcome.best
    assert best is not None, describe_miss(outcome.scores)
    assert best.candidate.artists and "Hypnotized" in best.candidate.title
    assert "Extended" in best.candidate.title or best.candidate.from_isrc_query
    assert abs((best.candidate.duration_s or 0) - 346) <= SETTINGS.duration_tolerance_s
    logging.getLogger(__name__).info(
        "live best: %s %.3f %s", best.candidate.video_id, best.confidence, best.reasons
    )


@pytest.mark.live
async def test_live_text_search_over_ipv4(tmp_path: Path) -> None:
    """The text-query path (no ISRC) through an IPv4-only session; nothing is downloaded."""
    track = mk_track(
        "spotify",
        "spotify:track:live",
        title="Levels",
        artists=["Avicii"],
        mix="Radio Edit",
        duration_ms=199_906,
    )
    resolver, _ = await start_resolver(tmp_path, None, settings={"force_ipv4": True})
    try:
        outcome = await resolver.find_match(track)
    finally:
        await resolver.stop()
    best = outcome.best
    assert best is not None, describe_miss(outcome.scores)
    assert outcome.queries[0] == "Avicii Levels Radio Edit"
    assert "Avicii" in best.candidate.artists and "Levels" in best.candidate.title
    assert abs((best.candidate.duration_s or 0) - 199.906) <= SETTINGS.duration_tolerance_s
    logging.getLogger(__name__).info(
        "live best: %s %.3f %s", best.candidate.video_id, best.confidence, best.reasons
    )
