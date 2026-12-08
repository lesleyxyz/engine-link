"""Load on the whole stack (run_hub, the real hub-edge, hub-probe as the player).

- 20 back-to-back SearchTracks, every one answered inside the player's 5 s deadline,
  while the Disco provider answers with jitter and every fifth query hangs in the Slow
  provider (those searches answer without it, at the edge's 4 s search budget).
- Fast scrolling: a 500-track list read in pages of 25, ten times back to back, with no
  read past the deadline.

Timings are printed (``pytest -s``).
"""

from __future__ import annotations

import statistics
from pathlib import Path

import pytest

from tests.stack_support import (  # noqa: F401 (fixtures)
    LOCAL_TRACKS,
    PLAYER_DEADLINE_S,
    Binaries,
    Controls,
    build_binaries,
    report_timings,
    run_stack,
    stack_environment,
)

pytestmark = pytest.mark.stack


@pytest.fixture(scope="session")
def binaries(tmp_path_factory: pytest.TempPathFactory) -> Binaries:
    return build_binaries(tmp_path_factory)


DEADLINE_MS = PLAYER_DEADLINE_S * 1000
SEARCHES = 20
HANGING = {f"tone {n:02d}" for n in range(5, SEARCHES + 1, 5)}
SCROLLS = 10


async def test_back_to_back_searches_meet_the_deadline(binaries: Binaries, tmp_path: Path) -> None:
    queries = [f"tone {n:02d}" for n in range(1, SEARCHES + 1)]
    controls = Controls(slow=dict.fromkeys(HANGING, "hang"), disco_latency_s=(0.05, 0.4))
    async with run_stack(binaries, tmp_path, controls=controls) as stack:
        run = await stack.probe(
            "-checks", "trust,library",
            "-search-repeat", str(SEARCHES),
            "-search-queries", ",".join(queries),
            timeout=300,
        )  # fmt: skip
    assert run.ok, run.summary()
    calls = run.report["search_load"]
    assert [call["query"] for call in calls] == queries
    timings = [(f"{call['query']!r} ({call['rows']} rows)", call["ms"]) for call in calls]
    durations = [call["ms"] for call in calls]
    timings += [
        ("median", statistics.median(durations)),
        ("slowest", max(durations)),
        ("total", sum(durations)),
    ]
    report_timings(f"{SEARCHES} back-to-back searches (hanging: {sorted(HANGING)})", timings)
    for call in calls:
        assert not call.get("error"), call
        assert call["ms"] < DEADLINE_MS, call
        assert call["rows"] >= 1, call  # Local always has "Local Tone NN"
    # The searches the slow provider does not hold answer well before the budget.
    quick = [call["ms"] for call in calls if call["query"] not in HANGING]
    assert statistics.median(quick) < 2000, quick


async def test_fast_scrolling_a_500_track_list(binaries: Binaries, tmp_path: Path) -> None:
    async with run_stack(binaries, tmp_path) as stack:
        run = await stack.probe(
            "-checks", "trust,library,playlist",
            "-playlist", "/Disco/Charts/Big 500",
            "-scroll-repeat", str(SCROLLS),
            timeout=300,
        )  # fmt: skip
        collection = await stack.probe("-checks", "trust,library,collection", "-scroll-repeat", "0")
    assert run.ok, run.summary()
    assert collection.ok, collection.summary()
    first = run.report["playlist"]
    assert first["rows"] == 500 and first["pages"] == [25] * 20
    reads = [first, *run.report["scroll_load"]]
    assert len(reads) == SCROLLS + 1
    for read in reads:
        assert not read.get("error"), read
        assert read["ms"] < DEADLINE_MS, read
        assert read["pages"] == [25] * 20, read
    assert collection.report["collection"]["rows"] == LOCAL_TRACKS
    totals = [read["ms"] for read in reads]
    report_timings(
        f"500-track list in pages of 25, read {len(reads)} times",
        [
            ("first read (cold)", first["ms"]),
            ("first read: first page", first["first_page_ms"]),
            ("median read", statistics.median(totals[1:])),
            ("slowest read", max(totals)),
            ("largest gap between two pages", max(read["max_gap_ms"] for read in reads)),
        ],
    )
