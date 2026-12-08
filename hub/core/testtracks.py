"""Hardware test files for stream on load, shown in a "Hub tests" folder.

``hub test-m4a`` writes two files into ``<data_dir>/test-tracks``:

- ``hub-test-padded.m4a``: a tone in exactly the stream-on-load M4A layout (``ftyp``, a big
  ``free`` box, ``moov``, ``mdat``, a trailing ``free`` box; ``mp4box.py``), encoded once
  with ffmpeg (AAC).
- ``hub-test-junk.wav``: a tone in the stream-on-load WAV layout (``JUNK`` padding chunk).

While at least one of them is there (or with ``[debug] test_tracks = true``, which writes
them at startup), the library tree ends with a "Hub tests" playlist holding them, so they
load on the player over the network, no USB stick needed. The hub serves them as they are,
at their exact size. Deleting the folder (``hub test-m4a --remove``) hides the playlist
again.
"""

from __future__ import annotations

import contextlib
import math
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from hub.core.models import Track
from hub.resolve import mp4box
from hub.resolve.base import MAX_FILE_SIZE, FileAudioSource, ext_for_path
from hub.resolve.wavstream import tone_wav

TEST_PROVIDER = "hubtest"  # the tracks' provider id
RESOLVER_ID = "hubtest"  # their blob tokens' resolver id
TESTS_DIR = "test-tracks"
M4A_NAME = "hub-test-padded.m4a"
WAV_NAME = "hub-test-junk.wav"
DEFAULT_SECONDS = 30.0
DEFAULT_FREE_BYTES = 400_000
DEFAULT_TAIL_BYTES = 200_000  # like an announced size with room to spare
TONE_HZ = 440.0


@dataclass(frozen=True)
class TestFile:
    key: str  # the track key: "m4a" or "wav"
    name: str
    title: str


TEST_FILES: tuple[TestFile, ...] = (
    TestFile("m4a", M4A_NAME, "M4A stream layout (ftyp, free, moov, mdat, free)"),
    TestFile("wav", WAV_NAME, "WAV stream layout (JUNK chunk)"),
)


def tests_dir(data_dir: Path) -> Path:
    return data_dir / TESTS_DIR


def present(data_dir: Path) -> list[TestFile]:
    """The test files that exist (registered) now. Blocking."""
    folder = tests_dir(data_dir)
    return [f for f in TEST_FILES if (folder / f.name).is_file()]


def tracks(data_dir: Path) -> list[Track]:
    """The registered test files as tracks of the ``hubtest`` provider. Blocking."""
    out: list[Track] = []
    for f in present(data_dir):
        path = tests_dir(data_dir) / f.name
        seconds = _duration_s(path)
        out.append(
            Track(
                provider=TEST_PROVIDER,
                key=f.key,
                title=f"Hub test: {f.title}",
                artists=["Hub"],
                album="Hub tests",
                genre="Test",
                duration_ms=round(seconds * 1000) if seconds else None,
                playable=True,
                extras={"file": f.name},
            )
        )
    return out


def source_for(data_dir: Path, key: str) -> FileAudioSource | None:
    """The file of test track ``key``, served as it is. Blocking."""
    found = next((f for f in TEST_FILES if f.key == key), None)
    if found is None:
        return None
    return FileAudioSource.from_path(tests_dir(data_dir) / found.name, resolver_id=RESOLVER_ID)


def reopen(data_dir: Path, locator: dict[str, Any]) -> FileAudioSource | None:
    """A test file's source from its blob locator: only the test files themselves, at the
    size handed out. Blocking."""
    path = locator.get("path")
    if not isinstance(path, str):
        return None
    name = Path(path).name
    if name not in {f.name for f in TEST_FILES}:
        return None
    source = FileAudioSource.from_path(tests_dir(data_dir) / name, resolver_id=RESOLVER_ID)
    if source is None or source.size != locator.get("size"):
        return None
    return source


def _duration_s(path: Path) -> float | None:
    ext = ext_for_path(path)
    try:
        if ext == "m4a":
            return mp4box.read_m4a(path).duration_s or None
        if ext == "wav":
            import wave

            with wave.open(os.fspath(path), "rb") as w:
                return w.getnframes() / w.getframerate()
    except Exception:
        return None
    return None


# --------------------------------------------------------------------------------------
# Writing the files
# --------------------------------------------------------------------------------------


def _creationflags() -> dict[str, Any]:
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NO_WINDOW}
    return {}


def encode_tone_m4a(ffmpeg: str, out: Path, *, seconds: float, frequency: float = TONE_HZ) -> None:
    """A stereo sine tone, AAC in M4A (moov first), with ffmpeg. Blocking."""
    argv = [
        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-f", "lavfi", "-i", f"sine=frequency={frequency:g}:sample_rate=44100:duration={seconds:g}",
        "-ac", "2", "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart",
        "-f", "mp4", "-y", os.fspath(out),
    ]  # fmt: skip
    done = subprocess.run(
        argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=120, **_creationflags()
    )
    if done.returncode != 0:
        detail = done.stderr.decode("utf-8", "replace").strip().splitlines()[-1:] or ["?"]
        raise RuntimeError(f"ffmpeg could not encode the tone: {detail[0][:200]}")


def write_m4a_test(
    data_dir: Path,
    *,
    ffmpeg: str,
    seconds: float = DEFAULT_SECONDS,
    free_bytes: int = DEFAULT_FREE_BYTES,
    tail_bytes: int = DEFAULT_TAIL_BYTES,
) -> tuple[Path, mp4box.M4aLayout]:
    """Write the M4A test file (a tone in the padded stream layout). Blocking."""
    folder = tests_dir(data_dir)
    folder.mkdir(parents=True, exist_ok=True)
    out = folder / M4A_NAME
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        plain = Path(tmp) / "tone.m4a"
        encode_tone_m4a(ffmpeg, plain, seconds=seconds)
        staged = Path(tmp) / M4A_NAME
        layout = mp4box.write_padded(
            plain, staged, free_total=free_bytes, extra_tail=_tail(tail_bytes)
        )
        if layout.total > MAX_FILE_SIZE:
            raise ValueError("the test file would be too large")
        os.replace(staged, out)
    return out, layout


def write_wav_test(
    data_dir: Path, *, seconds: float = DEFAULT_SECONDS, junk_bytes: int = 400_000
) -> Path:
    """Write the WAV test file (a tone with a JUNK padding chunk). Blocking."""
    folder = tests_dir(data_dir)
    folder.mkdir(parents=True, exist_ok=True)
    out = folder / WAV_NAME
    staged = folder / f".{WAV_NAME}.tmp"
    staged.write_bytes(tone_wav(seconds, junk_bytes=junk_bytes, frequency=TONE_HZ))
    os.replace(staged, out)
    return out


def ensure(data_dir: Path, ffmpeg: str | None) -> list[Path]:
    """Write whichever test file is missing (the M4A only with ffmpeg). Blocking."""
    written: list[Path] = []
    folder = tests_dir(data_dir)
    if not (folder / WAV_NAME).is_file():
        written.append(write_wav_test(data_dir))
    if ffmpeg and not (folder / M4A_NAME).is_file():
        written.append(write_m4a_test(data_dir, ffmpeg=ffmpeg)[0])
    return written


def remove(data_dir: Path) -> bool:
    """Delete the test files (the "Hub tests" folder disappears). Blocking."""
    folder = tests_dir(data_dir)
    existed = folder.exists()
    shutil.rmtree(folder, ignore_errors=True)
    return existed


def _tail(tail_bytes: int) -> int:
    """0, or at least a free box's header."""
    if tail_bytes <= 0:
        return 0
    return max(mp4box.MIN_FREE, tail_bytes)


def fingerprint(data_dir: Path) -> tuple[tuple[str, int, int], ...]:
    """What is registered now (names, sizes, mtimes): a change reshapes the tree."""
    folder = tests_dir(data_dir)
    out: list[tuple[str, int, int]] = []
    for f in TEST_FILES:
        with contextlib.suppress(OSError):
            st = (folder / f.name).stat()
            out.append((f.name, st.st_size, math.floor(st.st_mtime)))
    return tuple(out)
