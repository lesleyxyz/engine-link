"""A match's BPM and key on a track's rows: Beatport's values for a Spotify track matched
by ISRC (hub/core/trackmeta.py, migration 0004) and how the core records them and
refreshes the rows showing them (hub/core/service.py)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from hub.core.models import Track
from hub.core.service import HubCore
from hub.core.trackmeta import MatchedMetadata, apply_metadata
from tests.fakes import sample_track
from tests.test_service import World, next_matching, no_hierarchy_change, running


def beatport_match(**fields: object) -> Track:
    values: dict[str, object] = {"bpm": 126.0, "key_camelot": "8A", "key_text": "A min"}
    values.update(fields)
    return sample_track(provider="beatport", key="17000001", **values)


def test_beatport_values_win_over_reccobeats() -> None:
    estimated = sample_track(
        provider="spotify",
        bpm=125.4,
        key_camelot="9A",
        key_text="E min",
        extras={"bpm_source": "reccobeats", "key_source": "reccobeats", "other": 1},
    )
    meta = MatchedMetadata.of(beatport_match())
    shown = apply_metadata(estimated, meta)
    assert (shown.bpm, shown.key_camelot, shown.key_text) == (126.0, "8A", "A min")
    assert shown.extras == {"bpm_source": "beatport", "key_source": "beatport", "other": 1}
    # A match without a key keeps the estimate's key.
    bpm_only = apply_metadata(
        estimated, MatchedMetadata.of(beatport_match(key_camelot=None, key_text=None))
    )
    assert (bpm_only.bpm, bpm_only.key_camelot) == (126.0, "9A")
    assert bpm_only.extras["key_source"] == "reccobeats"
    assert MatchedMetadata.of(beatport_match(bpm=None, key_camelot=None, key_text=None)) is None


@pytest.fixture
async def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[World]:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    async with running(tmp_path) as w:
        yield w


async def test_a_match_shows_on_the_rows_and_refreshes_their_list(world: World) -> None:
    rows = await world.listed("spotify/liked")
    feed = world.core.subscribe_changes()

    await world.core.on_match_metadata(rows[0].ref, beatport_match())

    liked_id = await world.node_id("spotify/liked")
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch.playlist_ids == (liked_id,)
    first, second = (await world.listed("spotify/liked"))[:2]
    assert (first.bpm, first.key_index) == (126.0, 1)  # 8A
    assert second.bpm == rows[1].bpm and second.key_index == rows[1].key_index
    detail = await world.core.track_detail(first.wire_id, resolve=False)
    assert detail.track.bpm == 126.0
    # The same values again are no news: no second announcement.
    await world.core.on_match_metadata(rows[0].ref, beatport_match())
    await no_hierarchy_change(feed)
