"""Fit hints: how well a requested track mixes from the reference track (docs/party.md).

The DJ page shows a badge per queued request against the reference (the newest load with
a BPM or key, or one the DJ picks). Two parts, each scored on its own:

Tempo
    The change in percent of the reference BPM the track needs, half and double time
    counted (a 87 BPM track against a 174 BPM reference needs no change): <= 2 % gives
    60 points, <= 4 % 45, <= 6 % 30, <= 10 % 10, more 0.

Key (Camelot wheel)
    The same key 40; adjacent (number +-1 around the wheel, same letter) 32; relative
    (same number, A <-> B) 32; diagonal (+-1 and A <-> B) 20; anything else 0 ("clash").

``score`` is the sum (0 to 100). With only one part known (both tracks need a BPM for
tempo, both a key for key) that part is scaled to 100. Labels: great >= 85, good >= 60,
ok >= 35, else clash; "unknown" when neither part is known.

Pure functions: no I/O, no clock.
"""

from __future__ import annotations

import math

from hub.core.musickeys import MusicalKey, parse_key
from hub.party.models import Fit, FitLabel, KeyRelation

# (largest tempo change in percent, points), checked in order.
_TEMPO_POINTS: tuple[tuple[float, int], ...] = ((2.0, 60), (4.0, 45), (6.0, 30), (10.0, 10))
_TEMPO_MAX = 60
_KEY_POINTS: dict[KeyRelation, int] = {
    "same": 40,
    "adjacent": 32,
    "relative": 32,
    "diagonal": 20,
    "clash": 0,
}
_KEY_MAX = 40
# (lowest score, label), checked in order.
_LABELS: tuple[tuple[int, FitLabel], ...] = ((85, "great"), (60, "good"), (35, "ok"))
# BPMs outside this range are bad data (a provider's 0, a tag's 999), not a tempo.
_MIN_BPM, _MAX_BPM = 20.0, 400.0


def parse_camelot(value: str | MusicalKey | None) -> MusicalKey | None:
    """A key from Camelot ("8A", "08a", "8 A") or any spelling ``musickeys.parse_key``
    reads ("A min", "Am", "1m" Open Key); None when it is none of them."""
    if value is None or isinstance(value, MusicalKey):
        return value
    return parse_key(value)


def _wheel_distance(a: int, b: int) -> int:
    """Steps between two Camelot numbers around the wheel (12 is next to 1)."""
    diff = abs(a - b) % 12
    return min(diff, 12 - diff)


def key_relation(a: str | MusicalKey | None, b: str | MusicalKey | None) -> KeyRelation | None:
    """How key ``b`` relates to key ``a`` on the Camelot wheel; None when either is
    unknown. Symmetric."""
    ka, kb = parse_camelot(a), parse_camelot(b)
    if ka is None or kb is None:
        return None
    steps = _wheel_distance(ka.number, kb.number)
    same_letter = ka.minor == kb.minor
    if steps == 0:
        return "same" if same_letter else "relative"
    if steps == 1:
        return "adjacent" if same_letter else "diagonal"
    return "clash"


def _usable_bpm(value: float | None) -> float | None:
    if value is None or not math.isfinite(value) or not _MIN_BPM <= value <= _MAX_BPM:
        return None
    return float(value)


def bpm_delta_pct(reference: float | None, bpm: float | None) -> float | None:
    """The tempo change ``bpm`` needs to match ``reference``, in percent of the reference
    (absolute, one decimal), the closest of the track's tempo, its double and its half;
    None when either BPM is unknown or implausible."""
    ref, own = _usable_bpm(reference), _usable_bpm(bpm)
    if ref is None or own is None:
        return None
    best = min(abs(candidate - ref) for candidate in (own, own * 2.0, own / 2.0))
    return round(best / ref * 100.0, 1)


def tempo_points(delta_pct: float) -> int:
    for limit, points in _TEMPO_POINTS:
        if delta_pct <= limit:
            return points
    return 0


def label_of(score: int) -> FitLabel:
    for lowest, label in _LABELS:
        if score >= lowest:
            return label
    return "clash"


def fit(
    ref_bpm: float | None,
    ref_key: str | MusicalKey | None,
    bpm: float | None,
    key: str | MusicalKey | None,
) -> Fit:
    """How a track (``bpm``, ``key``) mixes from the reference (``ref_bpm``, ``ref_key``)."""
    delta = bpm_delta_pct(ref_bpm, bpm)
    relation = key_relation(ref_key, key)
    if delta is None and relation is None:
        return Fit(score=0, label="unknown")
    points = 0
    most = 0
    if delta is not None:
        points += tempo_points(delta)
        most += _TEMPO_MAX
    if relation is not None:
        points += _KEY_POINTS[relation]
        most += _KEY_MAX
    # Scaled to 100 when only one part is known; exactly the sum when both are.
    score = max(0, min(100, round(points * 100 / most)))
    return Fit(score=score, label=label_of(score), bpm_delta_pct=delta, key_relation=relation)
