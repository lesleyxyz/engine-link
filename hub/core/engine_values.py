"""Engine DJ's value semantics for keys, BPMs, ratings and browse-column filters.

Ground truth from the reverse engineering of Engine DJ 5.1.0 and Engine OS 5.0.4 (the
``enginedj-eaas`` findings 04, 06 and 10), which the Go edge reproduces:

- **Key** is an index 0..23 in Camelot-wheel order, 0 = 8B, 1 = 8A, 2 = 9B, 3 = 9A, ...,
  22 = 7B, 23 = 7A (``index = ((camelot_number - 8) mod 12) * 2 + (1 if minor else 0)``),
  or -1 when unknown. Players send key filter values as that index in decimal ("1" is 8A).
- **BPM** is filtered, listed in the browse columns and sorted by its rounded integer,
  ``CAST(bpm + 0.5 AS int)``: halves round up (126.5 -> 127), never to even.
- **Rating** is 0..100, 20 per star.

Browse-column filters (``TrackFilter``) inside the core carry canonical spellings the
providers understand: Camelot names for keys, integer strings for BPMs. ``engine_filters``
turns what Engine sends into that form.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from hub.core.models import FilterField, TrackFilter
from hub.core.musickeys import MusicalKey, parse_key
from hub.core.text import sanitize

KEY_COUNT = 24
NO_KEY = -1
MAX_RATING = 100
_MAX_INDEX_DIGITS = 2


def key_index(key: MusicalKey) -> int:
    """Engine's key index of ``key`` (0 = 8B, 1 = 8A, ... 23 = 7A)."""
    return ((key.number - 8) % 12) * 2 + (1 if key.minor else 0)


def key_from_index(index: int) -> MusicalKey | None:
    """The key behind an Engine key index, or None outside 0..23."""
    if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < KEY_COUNT:
        return None
    return MusicalKey(number=(index // 2 + 7) % 12 + 1, minor=index % 2 == 1)


def parse_key_index(value: object) -> int | None:
    """An Engine key index from a decimal string ("0".."23", what players send) or an
    int, else None. Signs, spaces and other digit scripts are refused."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value if 0 <= value < KEY_COUNT else None
    if not isinstance(value, str) or not 0 < len(value) <= _MAX_INDEX_DIGITS:
        return None
    if not (value.isascii() and value.isdigit()):
        return None
    number = int(value)
    return number if number < KEY_COUNT else None


def filter_key(value: str) -> MusicalKey | None:
    """A key filter value: Engine's decimal key index, or (leniently, Engine DJ itself
    matches nothing for them) any spelling ``parse_key`` understands, such as "8A"."""
    index = parse_key_index(value.strip()) if isinstance(value, str) else None
    if index is not None:
        return key_from_index(index)
    return parse_key(value) if isinstance(value, str) else None


def round_bpm(bpm: float | None) -> int | None:
    """The integer BPM Engine shows, sorts and filters by (``CAST(bpm + 0.5 AS int)``);
    None when unknown, not finite or not positive."""
    if bpm is None or isinstance(bpm, bool) or not isinstance(bpm, int | float):
        return None
    if not math.isfinite(bpm) or bpm <= 0:
        return None
    rounded = math.floor(bpm + 0.5)
    return rounded if rounded > 0 else None


def parse_bpm_value(value: str) -> int | None:
    """A BPM filter value: Engine sends rounded integers ("128"); other numbers (" 127.6 ")
    are accepted and rounded the same way. None for anything else."""
    if not isinstance(value, str):
        return None
    try:
        number = float(value.strip())
    except ValueError:
        return None
    return round_bpm(number)


def rating_value(value: Any) -> int | None:
    """A 0..100 rating from a provider value, or None."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if not math.isfinite(value) or not 0 <= value <= MAX_RATING:
        return None
    return math.floor(value + 0.5)


def engine_filters(filters: Sequence[TrackFilter]) -> list[TrackFilter]:
    """Engine's browse-column filters in the core's canonical form.

    As Engine DJ does: filters on the same field merge (OR within a field, AND across
    fields), and a filter without values is dropped. Key values become Camelot names (from
    Engine's decimal key index, or any other spelling), BPM values integer strings, text
    values are sanitized; blank and unusable values are dropped. A filter whose values
    were all unusable is kept with no values: it matches nothing (``unsatisfiable``).
    """
    merged: dict[FilterField, list[str]] = {}
    for f in filters:
        if not f.values:
            continue
        values = merged.setdefault(f.field, [])
        for raw in f.values:
            value = _canonical(f.field, raw)
            if value is not None and value not in values:
                values.append(value)
    return [TrackFilter(field=field, values=values) for field, values in merged.items()]


def unsatisfiable(filters: Sequence[TrackFilter]) -> bool:
    """True when some filter can match no track at all (it has no values left)."""
    return any(not f.values for f in filters)


def _canonical(field: FilterField, raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    if field == "key":
        key = filter_key(raw)
        return key.camelot if key is not None else None
    if field == "bpm":
        bpm = parse_bpm_value(raw)
        return str(bpm) if bpm is not None else None
    return sanitize(raw) or None
