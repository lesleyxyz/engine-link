"""Spotify BPM and key (hub/providers/spotify/features.py): key conversion, ReccoBeats
batching and href mapping, the remembered 403 of Spotify's own endpoint, search that never
waits for the fill, and the library fill after a sync.

ReccoBeats goes through respx (``tests/fixtures/spotify/reccobeats/`` holds its answer
shape as seen live on 2026-10-25); Spotify's endpoint is FakeSpotify's ``audio-features``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from hub.core.models import HealthStatus, PageRequest, Track
from hub.providers.spotify import provider as provider_module
from hub.providers.spotify.features import (
    FOUND_TTL_S,
    MISS_TTL_S,
    OFFICIAL_UNAVAILABLE_TTL_S,
    RECCOBEATS_URL,
    AudioFeatures,
    FeaturesSettings,
    apply_features,
    key_from_pitch_class,
    parse_entry,
    parse_reccobeats,
)
from tests.conftest import FIXTURES
from tests.fakes import FakeClock, MemoryCache, PassthroughHttp, make_provider_context
from tests.test_spotify_fakes import CLIENT_ID, api_track, features_obj, tid, turi
from tests.test_spotify_provider import Env, q, web_track


def rb_entry(n: int, tempo: float, key: int, mode: int) -> dict[str, Any]:
    return {
        "id": f"rb-{n}",
        "href": f"https://open.spotify.com/track/{tid(n)}",
        "tempo": tempo,
        "key": key,
        "mode": mode,
    }


def reccobeats(
    router: respx.MockRouter, known: dict[str, dict[str, Any]], gate: asyncio.Event | None = None
) -> list[list[str]]:
    """Answer like ReccoBeats: known ids only, in reverse order, plus one id nobody asked
    for. Returns the id lists of the requests."""
    calls: list[list[str]] = []

    async def answer(request: httpx.Request) -> httpx.Response:
        ids = request.url.params["ids"].split(",")
        calls.append(ids)
        if gate is not None:
            await gate.wait()
        items = [known[i] for i in reversed(ids) if i in known]
        return httpx.Response(200, json={"content": [*items, rb_entry(999, 99.0, 0, 1)]})

    router.get(RECCOBEATS_URL).mock(side_effect=answer)
    return calls


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    e = Env(tmp_path)
    try:
        yield e
    finally:
        for p in e.providers:
            await p.stop()
        await e.http.aclose()


# --------------------------------------------------------------------------------------
# Conversion
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("key", "mode", "camelot"),
    [
        (9, 0, "8A"),  # A minor
        (0, 1, "8B"),  # C major
        (1, 1, "3B"),  # Db major
        (6, 0, "11A"),  # F# minor
        (-1, 1, None),  # no key detected
        (4, None, None),
        (12, 1, None),
        (True, 1, None),
    ],
)
def test_key_from_pitch_class(key: Any, mode: Any, camelot: str | None) -> None:
    found = key_from_pitch_class(key, mode)
    assert (found.camelot if found is not None else None) == camelot


def test_features_fill_only_what_a_track_lacks() -> None:
    body = json.loads((FIXTURES / "spotify/reccobeats/audio_features.json").read_text("utf-8"))
    found = parse_reccobeats(body, [tid(1), tid(2), tid(3)])
    assert set(found) == {tid(1), tid(2)}  # tid(99) was not asked for, tid(3) is absent

    track = Track(provider="spotify", key=turi(1), title="Mr. Brightside")
    filled = apply_features(track, found[tid(1)])
    assert (filled.bpm, filled.key_camelot, filled.key_text) == (148.114, "3B", "Db maj")
    assert filled.extras == {"bpm_source": "reccobeats", "key_source": "reccobeats"}

    unknown = parse_entry({"tempo": 0, "key": -1, "mode": 1}, "reccobeats")
    assert unknown is not None and unknown.empty
    own = track.model_copy(update={"bpm": 150.0})
    kept = apply_features(own, found[tid(1)])
    assert kept.bpm == 150.0 and "bpm_source" not in kept.extras and kept.key_camelot == "3B"


# --------------------------------------------------------------------------------------
# ReccoBeats batching
# --------------------------------------------------------------------------------------


@respx.mock(assert_all_called=False)
async def test_reccobeats_batches_dedupes_and_caches(
    tmp_path: Path, respx_mock: respx.MockRouter
) -> None:
    known = {tid(n): rb_entry(n, 120.0 + n, n % 12, n % 2) for n in range(1, 46) if n % 10}
    calls = reccobeats(respx_mock, known)
    clock = FakeClock()
    cache = MemoryCache(clock)
    http = PassthroughHttp()
    ctx = make_provider_context("spotify", None, tmp_path, http=http, cache=cache, clock=clock)
    service = AudioFeatures(
        ctx, FeaturesSettings(official=False), official=lambda: None, client_id=lambda: None
    )
    try:
        ids = [tid(n) for n in range(1, 46)]
        found = await service.fill([*ids, tid(1), tid(2)])
        assert [len(c) for c in calls] == [40, 5]  # ReccoBeats' maximum is 40 ids
        assert set(found) == set(known)
        third = found[tid(3)]
        assert third.key is not None and third.key.camelot == "5B"  # Eb major
        assert third.bpm == 123.0

        value, expires = cache.data["features:" + tid(10)]
        assert value == {"miss": True} and expires == clock.time() + MISS_TTL_S
        value, expires = cache.data["features:" + tid(3)]
        assert value["source"] == "reccobeats" and expires == clock.time() + FOUND_TTL_S
        assert "features:" + tid(999) not in cache.data

        assert await service.fill(ids) == found  # all known now: no request
        assert len(calls) == 2
    finally:
        await service.aclose()
        await http.aclose()


# --------------------------------------------------------------------------------------
# Spotify's endpoint
# --------------------------------------------------------------------------------------


@respx.mock(assert_all_called=False)
async def test_official_403_is_remembered_and_reccobeats_answers(
    env: Env, respx_mock: respx.MockRouter
) -> None:
    env.login()
    env.library()
    calls = reccobeats(respx_mock, {tid(n): rb_entry(n, 124.0, 9, 0) for n in (1, 2, 3)})
    provider = await env.start(web="off", audio_features="auto", reccobeats=True)

    official = env.fake.calls("api.spotify.com/v1/audio-features")
    assert len(official) == 1  # 403, as for every app created after 2024-11-27
    assert sorted(calls[0]) == [tid(1), tid(2), tid(3)]
    value, expires = env.cache.data[f"features-official:{CLIENT_ID}"]
    assert value == {"status": 403}
    assert expires == env.clock.time() + OFFICIAL_UNAVAILABLE_TTL_S
    health = await provider.health()
    assert health.status == HealthStatus.OK
    assert "BPM/key from ReccoBeats" in (health.reason or "")
    liked = await provider.browse("liked", PageRequest())
    assert [(t.bpm, t.key_camelot, t.extras["bpm_source"]) for t in liked.tracks] == [
        (124.0, "8A", "reccobeats")
    ] * 2

    # A restart (and a new track) does not ask Spotify's endpoint again.
    await provider.stop()
    env.fake.save(api_track(5, "New"), "2026-06-01T00:00:00Z")
    again = await env.start(web="off", audio_features="auto", reccobeats=True)
    assert len(env.fake.calls("api.spotify.com/v1/audio-features")) == 1
    assert calls[-1] == [tid(5)]
    assert "BPM/key from ReccoBeats" in ((await again.health()).reason or "")


@respx.mock(assert_all_called=False)
async def test_library_sync_fills_bpm_and_key_and_notifies(
    env: Env, respx_mock: respx.MockRouter
) -> None:
    env.login()
    env.library()
    env.fake.audio_features_status = 200
    env.fake.audio_features[tid(1)] = features_obj(1, 128.0, 9, 0)  # 2 and 3: null
    calls = reccobeats(respx_mock, {tid(2): rb_entry(2, 174.0, 0, 1)})  # 3: nobody knows it
    notified_with_bpm: list[bool] = []

    def notify() -> None:
        track = env.index.tracks.get(turi(2))
        notified_with_bpm.append(track is not None and track.bpm is not None)

    env._notify = notify  # type: ignore[method-assign]
    provider = await env.start(web="off", audio_features="auto", reccobeats=True)

    assert notified_with_bpm[-1] is True  # a notification after the values landed
    tracks = env.index.tracks
    assert (tracks[turi(1)].bpm, tracks[turi(1)].key_camelot) == (128.0, "8A")
    assert tracks[turi(1)].extras["key_source"] == "spotify"
    assert (tracks[turi(2)].bpm, tracks[turi(2)].key_camelot) == (174.0, "8B")
    assert tracks[turi(2)].extras["bpm_source"] == "reccobeats"
    assert tracks[turi(3)].bpm is None
    assert len(calls) == 1 and sorted(calls[0]) == [tid(2), tid(3)]

    # A resync keeps the values; the next fill finds the miss in the cache.
    assert await provider.sync_library(force=True) == "synced"
    assert env.index.tracks[turi(1)].bpm == 128.0
    official = len(env.fake.calls("api.spotify.com/v1/audio-features"))
    assert await provider.enrich_stored() == 0
    assert len(env.fake.calls("api.spotify.com/v1/audio-features")) == official
    assert len(calls) == 1


# --------------------------------------------------------------------------------------
# Search
# --------------------------------------------------------------------------------------


@respx.mock(assert_all_called=False)
async def test_search_never_waits_and_the_next_one_has_the_values(
    env: Env, respx_mock: respx.MockRouter
) -> None:
    env.web.search_result = [web_track(8, "Opus Live"), web_track(9, "Opus")]
    gate = asyncio.Event()
    calls = reccobeats(respx_mock, {tid(8): rb_entry(8, 126.0, 7, 1)}, gate=gate)
    provider = await env.start(reccobeats=True)

    page = await asyncio.wait_for(provider.search(q("opus")), 1.0)  # ReccoBeats hangs
    assert [t.bpm for t in page.tracks] == [None, None]
    assert page.cache_ttl_s == provider_module.PENDING_FEATURES_TTL_S
    await asyncio.wait_for(provider.search(q("opus live")), 1.0)  # same ids: not queued again

    gate.set()
    await provider.wait_features(5)
    assert calls == [[tid(8), tid(9)]]

    page = await provider.search(q("opus"))
    eight, nine = page.tracks
    assert (eight.bpm, eight.key_camelot, eight.extras["bpm_source"]) == (126.0, "9B", "reccobeats")
    assert nine.bpm is None  # a miss, remembered
    assert page.cache_ttl_s == provider_module.SEARCH_TTL_S
    assert len(calls) == 1


# --------------------------------------------------------------------------------------
# Live
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_reccobeats(tmp_path: Path) -> None:
    http = PassthroughHttp()
    ctx = make_provider_context("spotify", None, tmp_path, http=http)
    service = AudioFeatures(
        ctx, FeaturesSettings(official=False), official=lambda: None, client_id=lambda: None
    )
    try:
        found = await service.fill(["3n3Ppam7vgaVa1iaRUc9Lp"])  # Mr. Brightside
    finally:
        await service.aclose()
        await http.aclose()
    features = found["3n3Ppam7vgaVa1iaRUc9Lp"]
    assert features.bpm is not None and 140 < features.bpm < 156
    assert features.key is not None and features.key.camelot == "3B"  # Db major
