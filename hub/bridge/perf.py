"""Bridge payloads for player write-back (docs/bridge-api.md, "Write-back"): ``PUT
/perf/<n>``, ``PUT /analysis/<n>``, ``GET /perf/<n>`` and the ``performance`` object of
``/track`` get_track answers. Blobs travel as standard base64, exactly as the player sent
them (cues and loops as the edge re-encoded them into Engine's 8-slot blobs)."""

from __future__ import annotations

import base64
import binascii
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from hub.core.performance import (
    AnalysisResult,
    PerformanceUpdate,
    StoredPerformance,
    WriteResult,
)

MAX_BLOB_BYTES = 4 * 1024 * 1024  # an overview is about 3 KB; anything near this is garbage


class _Request(BaseModel):
    model_config = ConfigDict(extra="ignore")


def decode_blob(value: str) -> bytes:
    """Standard base64 (padded); ``ValueError`` for anything else or an oversized blob."""
    if not value:
        return b""
    if len(value) > (MAX_BLOB_BYTES * 4) // 3 + 4:
        raise ValueError("blob too large")
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("not base64") from None


def _b64(blob: bytes | None) -> str | None:
    return None if not blob else base64.b64encode(blob).decode("ascii")


class PerformanceSummary(_Request):
    """What the edge decoded from the blobs (``enginedj-eaas/perfdata``)."""

    sample_rate: float | None = None
    sample_count: float | None = None
    grid_bpm: float | None = None
    cues_set: int = Field(default=0, ge=0, le=8)
    loops_set: int = Field(default=0, ge=0, le=8)
    main_cue_manual: bool = False


class PerformanceWrite(_Request):
    token: str | None = None  # the media token the writing player got, if the edge knows
    peer: str | None = None
    beat_grid_b64: str = ""
    overview_b64: str = ""
    overview_rgb_b64: str = ""
    quick_cues_b64: str = ""
    loops_b64: str = ""
    active_on_load_loops: int = Field(default=0, ge=-(2**31), lt=2**31)
    decoded: PerformanceSummary = Field(default_factory=PerformanceSummary)

    def update(self) -> PerformanceUpdate:
        """The core's form; ``ValueError`` for a blob that is not base64."""
        d = self.decoded
        return PerformanceUpdate(
            beat_grid=decode_blob(self.beat_grid_b64),
            overview=decode_blob(self.overview_b64),
            overview_rgb=decode_blob(self.overview_rgb_b64),
            quick_cues=decode_blob(self.quick_cues_b64),
            loops=decode_blob(self.loops_b64),
            active_on_load_loops=self.active_on_load_loops,
            sample_rate=d.sample_rate,
            sample_count=d.sample_count,
            grid_bpm=d.grid_bpm,
            cues_set=d.cues_set,
            loops_set=d.loops_set,
            main_cue_manual=d.main_cue_manual,
        )


class AnalysisWrite(_Request):
    token: str | None = None
    peer: str | None = None
    bpm: float | None = None  # applied when > 0
    key: int | None = None  # Engine key index as written; applied when 0..23


def write_answer(result: WriteResult) -> dict[str, Any]:
    return {
        "audio_id": result.audio_id,
        "version": result.version,
        "complete": result.complete,
        "applied": result.applied,
    }


def analysis_answer(result: AnalysisResult) -> dict[str, Any]:
    return {
        "audio_id": result.audio_id,
        "version": result.version,
        "committed": result.committed,
        "changed": result.changed,
    }


def bridge_performance(stored: StoredPerformance | None) -> dict[str, Any] | None:
    """A ``BridgePerformance`` object, or None. Fields that are not served are null."""
    if stored is None:
        return None
    return {
        "version": stored.version,
        "complete": stored.complete,
        "beat_grid_b64": _b64(stored.beat_grid),
        "overview_b64": _b64(stored.overview),
        "overview_rgb_b64": _b64(stored.overview_rgb),
        "quick_cues_b64": _b64(stored.quick_cues),
        "loops_b64": _b64(stored.loops),
        "active_on_load_loops": stored.active_on_load_loops,
        "bpm": stored.bpm,
        "key": stored.key_index,
    }
