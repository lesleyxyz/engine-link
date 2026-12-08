"""Musical key parsing and formatting (Camelot, Open Key, classic notation).

Providers report keys in many spellings: Beatport ("A Minor", "G♯ Minor", or explicit
Camelot number and letter), file tags ("Am", "8A", "1m", "Abmin", "F# major") and so on.
``parse_key`` folds them all into one ``MusicalKey``; the display format Engine receives is
a config choice (``display.key_format``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

KeyFormat = Literal["camelot", "openkey", "text"]

# Camelot number -> (minor text, major text). Flats for the black keys, except F# and C#,
# matching the notation most DJ software prints next to the Camelot wheel.
_CAMELOT_TEXT: dict[int, tuple[str, str]] = {
    1: ("Ab min", "B maj"),
    2: ("Eb min", "F# maj"),
    3: ("Bb min", "Db maj"),
    4: ("F min", "Ab maj"),
    5: ("C min", "Eb maj"),
    6: ("G min", "Bb maj"),
    7: ("D min", "F maj"),
    8: ("A min", "C maj"),
    9: ("E min", "G maj"),
    10: ("B min", "D maj"),
    11: ("F# min", "A maj"),
    12: ("C# min", "E maj"),
}

# Pitch class (C=0) of the tonic for each Camelot number, minor and major.
_MINOR_PC = {1: 8, 2: 3, 3: 10, 4: 5, 5: 0, 6: 7, 7: 2, 8: 9, 9: 4, 10: 11, 11: 6, 12: 1}
_MAJOR_PC = {1: 11, 2: 6, 3: 1, 4: 8, 5: 3, 6: 10, 7: 5, 8: 0, 9: 7, 10: 2, 11: 9, 12: 4}
_PC_TO_CAMELOT_MINOR = {pc: n for n, pc in _MINOR_PC.items()}
_PC_TO_CAMELOT_MAJOR = {pc: n for n, pc in _MAJOR_PC.items()}

_NOTE_PC = {"c": 0, "d": 2, "e": 4, "f": 5, "g": 7, "a": 9, "b": 11}

_CAMELOT_RE = re.compile(r"^0?(1[0-2]|[1-9])\s*([ab])$", re.IGNORECASE)
_OPENKEY_RE = re.compile(r"^0?(1[0-2]|[1-9])\s*([dm])$", re.IGNORECASE)
_CLASSIC_RE = re.compile(
    r"^([a-g])\s*(#|♯|b|♭|sharp|flat)?\s*"
    r"(m|min|minor|moll|maj|major|dur|M)?$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class MusicalKey:
    number: int  # Camelot number 1..12
    minor: bool

    @property
    def camelot(self) -> str:
        return f"{self.number}{'A' if self.minor else 'B'}"

    @property
    def openkey(self) -> str:
        return f"{(self.number - 8) % 12 + 1}{'m' if self.minor else 'd'}"

    @property
    def text(self) -> str:
        minor_text, major_text = _CAMELOT_TEXT[self.number]
        return minor_text if self.minor else major_text

    def format(self, style: KeyFormat) -> str:
        if style == "camelot":
            return self.camelot
        if style == "openkey":
            return self.openkey
        return self.text


def from_camelot(number: int, letter: str) -> MusicalKey | None:
    """Build a key from Beatport-style ``camelot_number`` / ``camelot_letter`` fields."""
    if not 1 <= number <= 12 or letter.upper() not in ("A", "B"):
        return None
    return MusicalKey(number=number, minor=letter.upper() == "A")


def parse_key(value: str | None) -> MusicalKey | None:
    """Parse any common key spelling. Returns None for unknown or empty input."""
    if not value:
        return None
    text = value.strip().replace("-", " ").replace("_", " ")
    text = re.sub(r"\s+", " ", text)
    if not text:
        return None

    m = _CAMELOT_RE.match(text)
    if m:
        return MusicalKey(number=int(m.group(1)), minor=m.group(2).upper() == "A")

    m = _OPENKEY_RE.match(text)
    if m:
        open_number = int(m.group(1))
        camelot_number = (open_number - 1 + 7) % 12 + 1  # inverse of MusicalKey.openkey
        return MusicalKey(number=camelot_number, minor=m.group(2).lower() == "m")

    m = _CLASSIC_RE.match(text)
    if not m:
        return None
    note, accidental, quality = m.group(1), m.group(2), m.group(3)
    pc = _NOTE_PC[note.lower()]
    if accidental:
        acc = accidental.lower()
        if acc in ("#", "♯", "sharp"):
            pc += 1
        else:
            pc -= 1
    pc %= 12
    if quality is None:
        minor = False  # a bare note name ("A", "Bb") means major
    elif quality == "M":
        minor = False  # "AM" style: capital M means major
    else:
        minor = quality.lower() in ("m", "min", "minor", "moll")
    table = _PC_TO_CAMELOT_MINOR if minor else _PC_TO_CAMELOT_MAJOR
    return MusicalKey(number=table[pc], minor=minor)


def normalize_key(value: str | None) -> tuple[str | None, str | None]:
    """Return ``(key_camelot, key_text)`` for a Track, or ``(None, None)``."""
    key = parse_key(value)
    if key is None:
        return None, None
    return key.camelot, key.text
