"""End to end: run_hub with the real hub-edge, and hub-probe playing the SC LIVE 4.

Every test starts its own stack (``tests/stack_support.py``): Local over tagged tone
copies, the fake remote providers ``disco`` ("[DS]"), ``slow`` ("[SL]") and ``expired``
("[EX]"), and the fake acquiring resolver. The drills follow the brief's failure list:
a provider that times out, an expired login, no network, a restart, Wanted, phase-2
acquisition and a hub-edge crash. Timings are printed (``pytest -s``).
"""

from __future__ import annotations

import signal
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

import tests.stack_support as support
from hub.config import HubConfig
from hub.core.clock import SystemClock
from hub.core.models import HealthStatus
from hub.core.wanted import WantedList
from hub.resolve.mp4box import size_bound
from tests.stack_support import (  # noqa: F401 (fixtures)
    ACQUIRE_AAC_SOURCE,
    ACQUIRE_SOURCE,
    LOCAL_TRACKS,
    PLAYER_DEADLINE_S,
    TOP_LEVEL,
    Binaries,
    Controls,
    Stack,
    build_binaries,
    find_node,
    first_row,
    kill_process,
    music_hashes,
    report_timings,
    run_stack,
    sha256_of,
    stack_environment,
    standard_probe_args,
    tree_paths,
)

pytestmark = pytest.mark.stack


@pytest.fixture(scope="session")
def binaries(tmp_path_factory: pytest.TempPathFactory) -> Binaries:
    return build_binaries(tmp_path_factory)


DEADLINE_MS = PLAYER_DEADLINE_S * 1000


@pytest.fixture
async def stack(binaries: Binaries, tmp_path: Path) -> AsyncIterator[Stack]:
    async with run_stack(binaries, tmp_path) as running:
        yield running


def titles(rows: list[dict[str, Any]]) -> list[str]:
    return [row["title"] for row in rows]


def tagged(rows: list[dict[str, Any]], tag: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["title"].startswith(f"[{tag}] ")]


def untagged(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [row for row in rows if not row["title"].startswith("[")]


def check_timings(run: Any) -> list[tuple[str, float]]:
    return [(check["name"], check["ms"]) for check in run.report["checks"]]


# --------------------------------------------------------------------------------------
# The player session
# --------------------------------------------------------------------------------------


async def test_probe_passes_against_the_stack(stack: Stack) -> None:
    run = await stack.probe(*standard_probe_args())
    assert run.ok, run.summary()
    report = run.report
    report_timings("player session", check_timings(run))

    assert report["library_uuid"] == stack.handle.library_uuid
    top = [node["title"] for node in report["library"]]
    assert top[:2] == ["Search History", "Wanted"]
    assert set(TOP_LEVEL) <= set(top)

    collection = report["collection"]
    assert collection["rows"] == LOCAL_TRACKS
    assert collection["pages"] == [25, 11]
    assert all(not row["title"].startswith("[") for row in collection["tracks"])

    playlist = report["playlist"]
    assert playlist["title"] == "Top 60" and playlist["rows"] == 60
    assert playlist["pages"] == [25, 25, 10]
    assert titles(playlist["tracks"])[:2] == ["[DS] Disco Tone 001", "[DS] Disco Tone 002"]

    search = report["search"]
    assert search["ms"] < DEADLINE_MS
    rows = search["tracks"]
    assert rows and untagged(rows) and tagged(rows, "DS")
    assert not tagged(rows, "EX") and not tagged(rows, "SL")
    # Playable (Local) rows rank first.
    first_discovery = next(i for i, row in enumerate(rows) if row["title"].startswith("["))
    assert all(row["title"].startswith("[") for row in rows[first_discovery:])
    assert "House" in report["filters"]["genres"]

    play = report["play"]
    assert play["downloaded"] == play["file_size"] > 0
    assert play["sha256"] in music_hashes(stack.music)  # byte-identical to a Local file
    assert play["range"]["status"] == 206 and play["range"]["match"]
    assert play["url"].startswith("<C:") and play["url"].endswith(">")

    miss = report["miss"]
    assert miss["title"].startswith("[DS] ")
    assert miss["message"] == "Could not locate track"


# --------------------------------------------------------------------------------------
# Failure drills
# --------------------------------------------------------------------------------------


async def test_a_slow_provider_does_not_hold_the_search_and_lands_late(
    binaries: Binaries, tmp_path: Path
) -> None:
    controls = Controls(slow_default="late", late_delay_s=6.0)
    async with run_stack(binaries, tmp_path, controls=controls) as stack:
        run = await stack.probe(
            "-checks", "trust,library,search",
            "-search", "tone",
            "-events", "25s",
            "-wait-event", "content",
        )  # fmt: skip
        assert run.ok, run.summary()
        search = run.report["search"]
        # Answered within the deadline with the others' merged results.
        assert search["ms"] < DEADLINE_MS
        rows = search["tracks"]
        assert untagged(rows) and tagged(rows, "DS") and not tagged(rows, "SL")

        # The late results changed the Search History entry, and the player heard.
        history = find_node(run.report["library_after"], "/Search History/tone")
        assert history is not None, run.report["library_after"]
        content = [
            e for e in run.report["events"] if e["kind"] == "content" and e.get("playlist_ids")
        ]
        assert any(history["id"] in e["playlist_ids"] for e in content), run.report["events"]
        arrived = next(e["ms"] for e in content if history["id"] in e["playlist_ids"])

        after = await stack.probe("-checks", "trust,library,playlist", "-playlist", history["id"])
        assert after.ok, after.summary()
        listed = after.report["playlist"]["tracks"]
        assert titles(tagged(listed, "SL")) == [
            "[SL] Late Tone 1",
            "[SL] Late Tone 2",
            "[SL] Late Tone 3",
        ]
        assert untagged(listed) and tagged(listed, "DS")
        report_timings(
            "slow provider",
            [("search (answered without it)", search["ms"]), ("content change event", arrived)],
        )


async def test_an_expired_login_leaves_the_others_alone(stack: Stack) -> None:
    run = await stack.probe(*standard_probe_args())
    assert run.ok, run.summary()
    rows = run.report["search"]["tracks"]
    assert untagged(rows) and tagged(rows, "DS") and not tagged(rows, "EX")
    expired = find_node(run.report["library"], "/Expired")
    assert expired is not None and not expired.get("children")
    assert run.report["playlist"]["title"] == "Top 60" and run.report["playlist"]["rows"] == 60
    health = stack.handle.registry.health("expired")
    assert health.status != HealthStatus.OK, health
    assert stack.handle.registry.health("disco").status == HealthStatus.OK
    assert stack.controls.calls.get("expired.search", 0) >= 1


async def test_without_network_local_still_browses_searches_and_plays(stack: Stack) -> None:
    online = await stack.probe(*standard_probe_args(**{"-search": "stack album"}))
    assert online.ok, online.summary()

    stack.controls.offline = True
    # A tree rebuild while offline keeps the last known Disco tree (and its ids).
    stack.handle.core.trees.request_rebuild("disco")
    await stack.handle.core.trees.wait_idle(timeout=10)

    offline = await stack.probe(
        *standard_probe_args(
            **{"-search": "tone", "-miss-prefix": "", "-playlist": "/Local/All tracks"}
        )
    )
    assert offline.ok, offline.summary()
    report = offline.report
    rows = report["search"]["tracks"]
    assert rows and rows == untagged(rows)  # Local only
    assert report["search"]["ms"] < DEADLINE_MS
    assert report["collection"]["rows"] == LOCAL_TRACKS
    assert report["playlist"]["rows"] == LOCAL_TRACKS
    assert report["play"]["sha256"] in music_hashes(stack.music)
    assert stack.controls.calls.get("disco.search", 0) >= 1
    before, now = tree_paths(online.report["library"]), tree_paths(report["library"])
    for path in ("/Disco", "/Disco/Charts", "/Disco/Charts/Top 60", "/Disco/Charts/Big 500"):
        assert now.get(path) == before[path], path
    report_timings("offline", check_timings(offline))


async def test_ids_survive_a_restart(binaries: Binaries, tmp_path: Path) -> None:
    async with run_stack(binaries, tmp_path) as stack:
        first = await stack.probe(*standard_probe_args())
        assert first.ok, first.summary()
        uuid = stack.handle.library_uuid
    async with run_stack(binaries, tmp_path) as stack:
        assert stack.handle.library_uuid == uuid
        # The list opened before the restart, asked for by its old id.
        playlist_id = first.report["playlist"]["id"]
        second = await stack.probe(*standard_probe_args(**{"-playlist": playlist_id}))
        assert second.ok, second.summary()
    report = second.report
    assert report["library_uuid"] == first.report["library_uuid"] == uuid
    assert report["collection"]["tracks"] == first.report["collection"]["tracks"]
    assert report["playlist"]["tracks"] == first.report["playlist"]["tracks"]
    before, after = tree_paths(first.report["library"]), tree_paths(report["library"])
    assert before and all(after.get(path) == wire_id for path, wire_id in before.items()), (
        before,
        after,
    )
    # The search made before the restart is in Search History, under the same ids.
    assert "/Search History/tone" in after
    assert report["miss"]["track_id"] == first.report["miss"]["track_id"]


async def test_write_back_survives_a_restart(binaries: Binaries, tmp_path: Path) -> None:
    """A deck loads a track (the first load streams it as an M4A while it is acquired),
    analyses it and sets a hot cue and a loop (PutEvents through hub-edge's Writer); the
    reload serves them from the stored original, and so does a load after a restart."""
    async with run_stack(binaries, tmp_path) as stack:
        listing = await stack.probe(
            "-checks", "trust,library,playlist", "-playlist", "/Disco/Acquire"
        )
        assert listing.ok, listing.summary()
        number = str(
            first_row(listing.report["playlist"]["tracks"], "[DS] Acquire Tone 2")["number"]
        )
        write = await stack.probe("-checks", "trust,write", "-write-number", number)
        assert write.ok, write.summary()
        assert write.report["write"]["before"]["beat_grid_bytes"] == 0
    async with run_stack(binaries, tmp_path) as stack:
        again = await stack.probe("-checks", "trust,perf", "-perf-number", number)
        assert again.ok, again.summary()
    written, served = write.report["write"], again.report["perf"]
    assert served["beat_grid_sha256"] == written["written_grid_sha256"]
    assert served["cues"] == {"0": written["cue_sample"]} and set(served["loops"]) == {"2"}
    assert served["bpm"] == 132
    report_timings(
        "write-back", [("PutEvents", max(written["writes_ms"])), ("reload", served["ms"])]
    )


async def test_wanted_flow(stack: Stack) -> None:
    listing = await stack.probe(
        "-checks", "trust,library,playlist", "-playlist", "/Disco/Charts/Top 60"
    )
    assert listing.ok, listing.summary()
    track = listing.report["playlist"]["tracks"][4]
    assert track["title"] == "[DS] Disco Tone 005"

    miss = await stack.probe("-checks", "trust,miss", "-miss-number", str(track["number"]))
    assert miss.ok, miss.summary()
    assert miss.report["miss"]["message"] == "Could not locate track"
    assert miss.check("miss")["ms"] < DEADLINE_MS

    wanted = await stack.probe("-checks", "trust,library,playlist", "-playlist", "/Wanted")
    assert wanted.ok, wanted.summary()
    assert track["id"] in [row["id"] for row in wanted.report["playlist"]["tracks"]]
    entry = await WantedList(stack.handle.db, SystemClock()).get("disco:d-005")
    assert entry is not None and entry.request_count == 1
    # Only disco:acq-* can be acquired: this one stays Wanted (not acquirable).
    await stack.handle.resolvers.drain(timeout=30)
    entry = await WantedList(stack.handle.db, SystemClock()).get("disco:d-005")
    assert entry is not None and entry.status in ("wanted", "failed")
    assert stack.controls.acquired == []
    report_timings("wanted", [("GetTrack miss", miss.check("miss")["ms"])])


async def test_phase2_acquisition(binaries: Binaries, tmp_path: Path) -> None:
    # Without stream on load: the first load misses, the background loop acquires.
    sections = {"resolve": {"stream_on_load": False}}
    async with run_stack(binaries, tmp_path, sections=sections) as stack:
        await _phase2_acquisition(stack)


async def test_stream_on_load_plays_the_first_load(stack: Stack) -> None:
    listing = await stack.probe("-checks", "trust,library,playlist", "-playlist", "/Disco/Acquire")
    assert listing.ok, listing.summary()
    track = first_row(listing.report["playlist"]["tracks"], "[DS] Acquire Tone 2")
    rc = HubConfig().resolve
    # The fake source is AAC: the first load is an M4A (no WAV at all) of a size bound.
    size = size_bound(
        2000, 128.0, margin=rc.stream_margin, free_total=rc.free_bytes, slack_s=rc.max_length_diff_s
    )

    # The first GetTrack succeeds at once; the download completes with the announced
    # size once the fake resolver has delivered the original M4A.
    first = await stack.probe("-checks", "trust,play", "-play-number", str(track["number"]))
    assert first.ok, first.summary()
    report = first.report["play"]
    assert report["track_id"] == track["id"]
    assert report["get_track_ms"] < DEADLINE_MS
    assert report["downloaded"] == report["file_size"] == size
    assert report["url"].endswith(".m4a>")
    assert stack.controls.acquired == ["disco:acq-2"]
    entry = await WantedList(stack.handle.db, SystemClock()).get("disco:acq-2")
    assert entry is not None and entry.status == "resolved"

    # Later loads serve the stored original at its exact size; only it was stored.
    second = await stack.probe("-checks", "trust,play", "-play-number", str(track["number"]))
    assert second.ok, second.summary()
    again = second.report["play"]
    assert again["url"].endswith(".m4a>")
    assert again["file_size"] == ACQUIRE_AAC_SOURCE.stat().st_size
    assert again["sha256"] == sha256_of(ACQUIRE_AAC_SOURCE)
    assert again["range"]["match"]
    assert stack.controls.acquired == ["disco:acq-2"]  # acquired once
    report_timings(
        "stream on load",
        [
            ("first GetTrack", report["get_track_ms"]),
            ("first download (acquire + decode)", report["download_ms"]),
            ("second download", again["download_ms"]),
        ],
    )


async def _phase2_acquisition(stack: Stack) -> None:
    listing = await stack.probe("-checks", "trust,library,playlist", "-playlist", "/Disco/Acquire")
    assert listing.ok, listing.summary()
    track = first_row(listing.report["playlist"]["tracks"], "[DS] Acquire Tone 1")

    miss = await stack.probe("-checks", "trust,miss", "-miss-number", str(track["number"]))
    assert miss.ok, miss.summary()

    # The fake resolver acquires it in the background.
    await stack.handle.resolvers.drain(timeout=30)
    assert stack.controls.acquired == ["disco:acq-1"]

    play = await stack.probe("-checks", "trust,play", "-play-number", str(track["number"]))
    assert play.ok, play.summary()
    report = play.report["play"]
    assert report["track_id"] == track["id"]
    assert report["downloaded"] == report["file_size"] == ACQUIRE_SOURCE.stat().st_size
    assert report["sha256"] == sha256_of(ACQUIRE_SOURCE)  # byte-identical
    assert report["range"]["match"]
    entry = await WantedList(stack.handle.db, SystemClock()).get("disco:acq-1")
    assert entry is not None and entry.status == "resolved"
    report_timings(
        "phase 2",
        [
            ("GetTrack miss", miss.check("miss")["ms"]),
            ("GetTrack after acquisition", report["get_track_ms"]),
            ("download", report["download_ms"]),
        ],
    )


async def test_a_crashed_edge_is_restarted(stack: Stack) -> None:
    before = await stack.probe(*standard_probe_args())
    assert before.ok, before.summary()
    edge = stack.handle.edge
    assert edge is not None
    old_pid = edge.pid
    assert old_pid is not None
    restarts = edge.restarts
    kill_process(old_pid)
    new_pid = await stack.wait_edge(other_than=old_pid, timeout=30)
    assert new_pid != old_pid and edge.restarts == restarts + 1

    after = await stack.probe(*standard_probe_args(**{"-miss-prefix": ""}))
    assert after.ok, after.summary()
    assert after.report["library_uuid"] == before.report["library_uuid"]
    assert after.report["collection"]["tracks"] == before.report["collection"]["tracks"]
    assert (
        tree_paths(after.report["library"])["/Disco/Charts/Top 60"]
        == (tree_paths(before.report["library"])["/Disco/Charts/Top 60"])
    )


# --------------------------------------------------------------------------------------
# The support code's platform paths
# --------------------------------------------------------------------------------------


def test_without_go_the_stack_tests_skip(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    monkeypatch.setattr(support, "_built", {})
    monkeypatch.setattr(support.shutil, "which", lambda name: None)
    with pytest.raises(pytest.skip.Exception, match="go is not installed"):
        build_binaries(tmp_path_factory)
    with pytest.raises(pytest.skip.Exception, match="go is not installed"):
        build_binaries(tmp_path_factory)  # remembered: no second lookup needed


@pytest.mark.parametrize("platform", ["win32", "linux"])
def test_kill_process_on_each_platform(monkeypatch: pytest.MonkeyPatch, platform: str) -> None:
    killed: list[tuple[int, int]] = []
    monkeypatch.setattr(support.sys, "platform", platform)
    monkeypatch.setattr(support.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    kill_process(1234)
    want = signal.SIGTERM if platform == "win32" else getattr(signal, "SIGKILL", 9)
    assert killed == [(1234, want)]
