"""beatportdl resolver: downloads Beatport tracks with beatportdl (phase 2).

Entry point ``hub.resolve.beatportdl:BeatportDlResolver``, configured under
``[resolvers.beatportdl]``. beatportdl (https://github.com/unspok3n/beatportdl) downloads
from the user's own Beatport streaming plan: 256 kbps AAC in M4A (``high``, the default)
or 44.1 kHz FLAC (``lossless``) with Professional, 128 kbps AAC (``medium``) with Advanced,
128 kbps AAC through the HLS stream (``medium-hls``, Essential; needs ffmpeg). The file is
stored as beatportdl delivers it, never converted; AAC also lets stream on load serve the
first load as an M4A (``stream_hint``). It logs in with the account's
username and password and keeps the OAuth token in ``beatportdl-credentials.json``.

How the tool is driven (the v1.0.7 release and the main branch after it behave the same
here unless noted):

- Its command line takes track URLs only (newer builds add ``-q``, which 1.0.7 rejects, so
  none is passed). Everything else, the download directory included, comes from
  ``beatportdl-config.yml``. That file and the token cache are looked up in the working
  directory and next to the executable: 1.0.7 tries the executable's directory first,
  newer builds the working directory first (then the XDG directories on Linux).
- So every run gets a fresh working directory under ``<data_dir>/jobs`` holding a generated
  ``beatportdl-config.yml`` (mode 0600; it holds the password and is removed after the
  run) and a copy of the hub's token cache ``<data_dir>/beatportdl-credentials.json``
  (``{}`` before the first login; a new or refreshed token is copied back afterwards).
- The config points ``downloads_directory`` at a fresh ``audio_cache.work_dir()`` and sets
  ``track_file_template: "{id}"`` without context folders, so the track arrives as
  ``<track id>.flac`` (or ``.m4a``), and ``show_progress: false`` for plain log lines.
- ``isolate`` (on by default) runs a private copy of the executable from ``<data_dir>/bin``,
  so a ``beatportdl-config.yml`` or token cache next to the user's own beatportdl, where
  its first interactive run puts them, never wins over the hub's files under 1.0.7.
- The username and password are the Beatport provider's: ``beatport.username`` and
  ``beatport.password`` in the secrets store (environment ``BEATPORT_USERNAME`` /
  ``BEATPORT_PASSWORD``, the OS keyring or the hub's secrets file), so the account is set
  once for discovery and downloads (``secrets_namespace`` makes the chain hand this
  resolver the ``beatport`` secrets view). With ``config_file``, the user's own
  beatportdl config is the base of every per-run config (credentials when no secret has
  them, tag mappings, key system, proxy, ...) and only the keys the hub needs change.

beatportdl reports problems as text, and its exit status says little: with stdin closed it
exits 0 (newer builds) or 1 (1.0.7, after "Error reading input string: EOF") once its URLs
are done, whatever happened to them. A run is therefore judged by the audio file it left
in the download directory, which is verified before it is stored, and a failure by the
output (stdout and stderr tails, bounded, with secrets cut out):

- ``NotAcquirable``: no credentials, login refused, track not found, territory restricted,
  a plan that does not include the download or the quality, a file Engine cannot play, a
  config beatportdl rejects, no beatportdl program.
- ``AcquisitionFailed``: network errors, Beatport server errors and rate limits, a crash, a
  file that does not parse as audio, a timeout (the process tree is killed).

``resolve()`` returns None: the ``cache`` resolver serves what ``prepare()`` stored.

ISRC matching (``match_isrc``, on by default; ``bpmatch.py``): tracks of
``match_providers`` (Spotify) with an ISRC are looked up on Beatport through the Beatport
provider, verified version-aware, and the best match is downloaded as above, stored as
``beatport:<id>`` and linked to the track. Without Beatport credentials, or when Beatport
has no confident match, the track is ``NotAcquirable`` here and ``ytmatch`` takes over.

Text matching (``match_youtube``, on by default): a YouTube track whose video cannot be
downloaded for good and that ytmatch found no other upload of (the chain asks this
resolver last for YouTube tracks, as a fallback) is searched on Beatport by artists, title
and mix, verified with a higher bar (``match_text_min_confidence``) and both lengths
known, downloaded and linked like an ISRC match.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import os
import platform
import re
import shutil
import stat
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal, TypeVar
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

from hub.core.models import Track
from hub.core.text import sanitize
from hub.resolve.audio_cache import probe_audio
from hub.resolve.base import (
    MAX_FILE_SIZE,
    SUFFIX_TO_EXT,
    AcquisitionError,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioSource,
    BaseResolver,
    CachedAudio,
    NotAcquirable,
    ResolverContext,
    StreamHint,
)
from hub.resolve.bpmatch import (
    describe_isrc_miss,
    describe_text_miss,
    fingerprint,
    lookup_isrc,
    matcher_settings,
    rank_isrc_matches,
    score_isrc_matches,
    score_text_matches,
    search_beatport,
    text_query,
)
from hub.resolve.command import CommandResult, choose_file, run_command
from hub.resolve.match import MatchScore, NegativeCache, normalize_isrc

T = TypeVar("T")

RESOLVER_ID = "beatportdl"
BEATPORT_PROVIDER = "beatport"

CONFIG_FILENAME = "beatportdl-config.yml"
TOKEN_CACHE_FILENAME = "beatportdl-credentials.json"
# Files beatportdl reads or writes next to its executable; never next to the private copy.
TOOL_FILES = (CONFIG_FILENAME, TOKEN_CACHE_FILENAME, "error.log", "beatportdl-err.log")
TRACK_URL = "https://www.beatport.com/track/{slug}/{id}"

Quality = Literal["lossless", "high", "medium", "medium-hls"]
DEFAULT_QUALITY: Quality = "high"  # AAC in M4A, as Beatport streams it
# What each quality delivers: AAC at this bitrate (kbps), or FLAC (None).
QUALITY_KBPS: dict[str, float | None] = {
    "lossless": None,
    "high": 256.0,
    "medium": 128.0,
    "medium-hls": 128.0,
}
YOUTUBE_PROVIDER = "youtube"
WINDOWS_ASSET = "beatportdl-windows-amd64.exe"  # the release asset for Windows

OUTPUT_TAIL_BYTES = 16 * 1024  # of stdout and of stderr
MIN_REDACTED_LEN = 4  # secret values this long or longer are cut out of the tool's output
MAX_MESSAGE_CHARS = 200
MAX_SCANNED_FILES = 1000
MAX_CONFIG_BYTES = 1024 * 1024
MAX_TOKEN_BYTES = 64 * 1024
STOP_TIMEOUT_S = 5.0
JOB_PREFIX = "job-"
STAMP_FILENAME = ".source.json"  # which executable the private copy was made from
ISRC_NEGATIVE_FILENAME = "isrc-negative.json"  # ISRC lookups without a confident match
TEXT_NEGATIVE_FILENAME = "text-negative.json"  # text searches without a confident match

_TRACK_ID_RE = re.compile(r"[0-9]{1,15}")
_SLUG_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_BATCH_SUFFIXES = frozenset({".bat", ".cmd"})
_ARM64_MACHINES = frozenset({"arm64", "aarch64", "arm64e", "armv8", "armv8l"})
# Side files that are not a download in an unexpected format.
_SIDE_SUFFIXES = frozenset(
    {".jpg", ".jpeg", ".png", ".webp", ".txt", ".log", ".json", ".yml", ".yaml", ".tmp", ".part"}
)


class BeatportDlSettings(BaseModel):
    """The ``[resolvers.beatportdl]`` section."""

    model_config = ConfigDict(extra="forbid")

    # The program: a path, a name looked up on PATH, or an argv prefix such as
    # ["/usr/bin/python3", "/opt/wrapper.py"] (absolute paths: it runs in a job directory).
    # None: "beatportdl" (beatportdl.exe) or a release asset name on PATH.
    binary: str | list[str] | None = None
    # beatportdl's ``quality``. None: config_file's quality, else "high" (256 kbps AAC in
    # M4A). "lossless" (FLAC) is allowed; stream on load then serves a WAV on first load.
    quality: Quality | None = None
    timeout_s: float = Field(default=600.0, gt=0)  # one run; the process tree is killed after
    max_parallel: int = Field(default=1, ge=1)  # beatportdl runs at once
    # Run a private copy of the executable from <data_dir>/bin, so beatportdl's own config
    # and token cache next to the original are never read. Single executables only.
    isolate: bool = True
    # The user's own beatportdl-config.yml, used as the base of every per-run config.
    config_file: Path | None = None
    proxy: str | None = Field(default=None, repr=False)  # beatportdl's ``proxy`` option
    work_dir: Path | None = None  # per-run working directories; None: <data_dir>/jobs
    # ISRC matching (bpmatch.py): tracks of these providers that carry an ISRC are looked
    # up on Beatport through the Beatport provider and, on a confident version-aware
    # match, downloaded from Beatport (before ytmatch tries YouTube).
    match_isrc: bool = True
    match_providers: list[str] = Field(default_factory=lambda: ["spotify"])
    match_min_confidence: float = Field(default=0.85, ge=0.0, le=1.0)
    match_duration_tolerance_s: float = Field(default=3.0, ge=0.0)
    # A "no match" is remembered this long before the ISRC is looked up again.
    match_negative_ttl_s: float = Field(default=7 * 24 * 3600, ge=0.0)
    # Fallback for YouTube tracks whose video is gone for good (after ytmatch found no
    # other upload): a Beatport search by artists, title and mix, with a higher bar.
    match_youtube: bool = True
    match_text_min_confidence: float = Field(default=0.92, ge=0.0, le=1.0)

    @field_validator("binary")
    @classmethod
    def _program_given(cls, value: str | list[str] | None) -> str | list[str] | None:
        if value is None:
            return None
        if isinstance(value, str):
            if not value.strip():
                raise ValueError("binary cannot be empty")
            return value
        if not value or not value[0].strip():
            raise ValueError("binary needs at least the program to run")
        return value


def coerce_settings(value: Any) -> BeatportDlSettings:
    """``ctx.settings`` as BeatportDlSettings: None gives the defaults, a table is validated."""
    if value is None:
        return BeatportDlSettings()
    if isinstance(value, BeatportDlSettings):
        return value
    if isinstance(value, BaseModel):
        value = value.model_dump()
    if isinstance(value, Mapping):
        return BeatportDlSettings.model_validate(dict(value))
    raise TypeError(f"[resolvers.beatportdl] must be a table, not {type(value).__name__}")


# --------------------------------------------------------------------------------------
# Finding the program
# --------------------------------------------------------------------------------------


class ProgramNotFound(Exception):
    """No usable beatportdl program (a configuration problem)."""


def default_program_names() -> tuple[str, ...]:
    """What to look for on PATH when ``binary`` is not set: beatportdl itself, then the
    release asset names for this OS (this machine's architecture first)."""
    if os.name == "nt":
        return ("beatportdl.exe", WINDOWS_ASSET)
    arm = platform.machine().lower() in _ARM64_MACHINES
    arch, other = ("arm64", "amd64") if arm else ("amd64", "arm64")
    system = "darwin" if sys.platform == "darwin" else "linux"
    return ("beatportdl", f"beatportdl-{system}-{arch}", f"beatportdl-{system}-{other}")


def find_program(binary: str | Sequence[str] | None) -> list[str]:
    """The argv prefix that runs beatportdl, its program as an absolute path.

    Raises ``ProgramNotFound``. On Windows, batch files are refused: Windows runs them
    through cmd.exe, which parses its arguments again. Blocking (it searches PATH).
    """
    if binary is None:
        names = default_program_names()
        for name in names:
            found = shutil.which(name)
            if found:
                return [_usable(found)]
        raise ProgramNotFound(
            f"beatportdl was not found on PATH (looked for {', '.join(names)});"
            " install it or set binary"
        )
    argv = [binary] if isinstance(binary, str) else list(binary)
    program = os.path.expanduser(argv[0])
    found = shutil.which(program)
    if found is None:
        hint = ""
        if os.name != "nt" and os.path.isfile(program):
            hint = " (chmod +x it)"
        raise ProgramNotFound(f"{argv[0]} was not found or is not executable{hint}")
    return [_usable(found), *argv[1:]]


def _usable(path: str) -> str:
    if os.name == "nt" and os.path.splitext(path)[1].lower() in _BATCH_SUFFIXES:
        raise ProgramNotFound(
            f"{path} is a batch file, which Windows runs through cmd.exe;"
            " point binary at beatportdl.exe"
        )
    return os.path.abspath(path)


def private_copy(source: str, bin_dir: Path, *, refresh: bool = True) -> str:
    """A copy of the executable ``source`` in ``bin_dir``, made, or remade when ``source``
    changed (only when ``refresh``: a running copy cannot be replaced on Windows).

    beatportdl reads ``beatportdl-config.yml`` and its token cache next to its executable
    (1.0.7 even before the working directory), so those files are removed from ``bin_dir``.
    Blocking.
    """
    src = Path(source).resolve()
    st = src.stat()
    bin_dir.mkdir(parents=True, exist_ok=True)
    for name in TOOL_FILES:
        with contextlib.suppress(FileNotFoundError):
            (bin_dir / name).unlink()
    dest = bin_dir / src.name
    stamp = bin_dir / STAMP_FILENAME
    wanted = {"source": os.fspath(src), "size": st.st_size, "mtime_ns": st.st_mtime_ns}
    try:
        current = json.loads(stamp.read_text(encoding="utf-8")) == wanted
        current = current and dest.stat().st_size == st.st_size
    except (OSError, ValueError):
        current = False
    if current or (not refresh and dest.is_file()):
        return os.fspath(dest)
    part = bin_dir / f".{src.name}.{uuid.uuid4().hex[:8]}.part"
    try:
        shutil.copy2(src, part)  # keeps the mode bits (the execute permission)
        os.replace(part, dest)
    except OSError:
        if dest.is_file():  # in use (Windows): keep running the older copy for now
            return os.fspath(dest)
        raise
    finally:
        with contextlib.suppress(OSError):
            part.unlink()
    stamp.write_text(json.dumps(wanted), encoding="utf-8")
    for entry in bin_dir.iterdir():  # copies of an executable used before
        if entry.name not in (dest.name, STAMP_FILENAME) and entry.is_file():
            with contextlib.suppress(OSError):
                entry.unlink()
    return os.fspath(dest)


# --------------------------------------------------------------------------------------
# The per-run config
# --------------------------------------------------------------------------------------


def yaml_quote(value: str) -> str:
    """``value`` as a YAML double-quoted scalar (which is also a valid JSON string).

    Quotes, backslashes, control characters and the characters YAML 1.1 reads as line
    breaks are escaped as ``\\uXXXX``; everything else is written as is. Raises
    ``ValueError`` for lone surrogates, which neither format can carry. The message never
    contains the value (it may be a password).
    """
    parts = ['"']
    for ch in value:
        code = ord(ch)
        if ch in ('"', "\\"):
            parts.append("\\" + ch)
        elif 0x20 <= code < 0x7F:
            parts.append(ch)
        elif 0xD800 <= code <= 0xDFFF:
            raise ValueError("the value contains a lone surrogate")
        elif (
            code < 0x20 or 0x7F <= code <= 0x9F or code in (0x2028, 0x2029, 0xFEFF, 0xFFFE, 0xFFFF)
        ):
            parts.append(f"\\u{code:04x}")
        else:
            parts.append(ch)
    parts.append('"')
    return "".join(parts)


def yaml_value(value: str | int | bool) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    return yaml_quote(value)


def hub_options(download_dir: Path) -> dict[str, str | int | bool]:
    """The beatportdl options every per-run config gets: one track as ``<id>.<ext>`` in
    ``download_dir``, plain log lines, no side files."""
    return {
        "downloads_directory": os.fspath(download_dir),
        "track_file_template": "{id}",
        "sort_by_context": False,
        "sort_by_label": False,
        "force_release_directories": False,
        "keep_cover": False,
        "track_exists": "overwrite",
        "show_progress": False,
        "write_error_log": False,
        "max_download_workers": 1,
        "max_global_workers": 1,
    }


# A top-level mapping key: plain, or quoted without escapes.
_TOP_KEY_RE = re.compile(r"""^(?:"([^"\\]*)"|'([^']*)'|([A-Za-z_][\w-]*))[ \t]*:(?=[ \t]|$)""")
_QUALITY_RE = re.compile(r"""^quality[ \t]*:[ \t]*["']?([A-Za-z-]+)""", re.MULTILINE)


def build_config(options: Mapping[str, str | int | bool], base: str | None = None) -> str:
    """The text of a ``beatportdl-config.yml``: ``base`` (the user's own config) without
    its top-level keys that ``options`` sets, then ``options``. Comments, nested blocks such
    as ``tag_mappings`` and every other key of ``base`` stay. Raises ``ValueError`` when a
    value cannot be written."""
    lines: list[str] = []
    if base:
        skipping = False
        for line in base.removeprefix("\ufeff").splitlines():
            if line.strip() == "...":
                continue  # a document end would hide the options appended below
            match = _TOP_KEY_RE.match(line)
            if match is not None:
                key = next(group for group in match.groups() if group is not None)
                skipping = key in options
            elif line.startswith(("- ", "-\t")) or line == "-":
                pass  # an entry of a block sequence belongs to the key above it
            elif line[:1] not in ("", " ", "\t", "#"):
                skipping = False  # any other top-level line ends the value being dropped
            if not skipping:
                lines.append(line)
    lines.extend(f"{key}: {yaml_value(value)}" for key, value in options.items())
    return "\n".join(lines) + "\n"


def base_quality(base: str | None) -> str | None:
    if not base:
        return None
    match = _QUALITY_RE.search(base.removeprefix("\ufeff"))
    return match.group(1) if match else None


# --------------------------------------------------------------------------------------
# Tracks
# --------------------------------------------------------------------------------------


def beatport_track_id(track: Track) -> str:
    """The Beatport track id in ``track.key``; ``NotAcquirable`` when it is not one."""
    key = track.key.strip() if isinstance(track.key, str) else ""
    if _TRACK_ID_RE.fullmatch(key) is None or int(key) <= 0:
        raise NotAcquirable(f"not a Beatport track id: {sanitize(repr(track.key), max_len=40)}")
    return str(int(key))


def track_url(track: Track, track_id: str) -> str:
    """The www.beatport.com URL beatportdl gets. Only the id matters to it; the slug (from
    the provider, when it is a plain one) shows up in its messages."""
    candidates: list[Any] = [track.extras.get("slug")]
    if track.web_url:
        parts = urlsplit(track.web_url).path.strip("/").split("/")
        if len(parts) >= 3 and parts[-3] == "track" and parts[-1] == track_id:
            candidates.append(parts[-2])
    slug = next((c for c in candidates if isinstance(c, str) and _SLUG_RE.fullmatch(c)), "track")
    return TRACK_URL.format(slug=slug, id=track_id)


# --------------------------------------------------------------------------------------
# Reading beatportdl's output
# --------------------------------------------------------------------------------------

_ANSI_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)?|[@-Z\\-_])")
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")
_URL_QUERY_RE = re.compile(r"(https?://[^\s?#\"'<>]+)[?#][^\s\"'<>]*")

# "[<url>] <step>: <error>" (errorLogWrapper); "[<url>] updating tags" has no colon.
_TRACK_ERROR_RE = re.compile(r"^\[[^\]\s]*\]\s+(?P<step>[^:\[\]]+?):\s+(?P<error>.+)$")
_LOGIN_ERROR_RE = re.compile(r"^beatport:\s+(?P<error>.+)$")  # FatalError("beatport", ...)
_SETUP_ERROR_RE = re.compile(
    r"^(?:load config|save config|get executable path|get working dir path):"
)
_CRASH_RE = re.compile(r"^(?:panic|fatal error):\s*\S.*|runtime error:\s*\S.*")
_OTHER_ERROR_RE = re.compile(
    r"^(?:handle URL:|flag provided but not defined:|invalid value .* for flag)"
)


def output_lines(*streams: bytes, redact: Callable[[str], str] | None = None) -> list[str]:
    """The non-empty lines of the tool's output: terminal escapes removed, any line break
    (\\n, \\r\\n, a bare \\r) splits, secrets cut out by ``redact`` before the text is
    cleaned, signed URLs' query strings dropped."""
    lines: list[str] = []
    for raw in streams:
        text = _ANSI_RE.sub("", raw.decode("utf-8", "replace"))
        if redact is not None:
            text = redact(text)
        for line in _LINE_BREAK_RE.split(text):
            cleaned = sanitize(_URL_QUERY_RE.sub(r"\1?…", line))
            if cleaned:
                lines.append(cleaned)
    return lines


@dataclass
class ToolReport:
    """What beatportdl's output says about one run."""

    lines: list[str]
    crash: str | None = None
    setup_error: str | None = None
    login_error: str | None = None
    track_errors: list[tuple[str, str]] = field(default_factory=list)  # (step, error)
    other_errors: list[str] = field(default_factory=list)
    asked_for_config: bool = False  # no config found: it started the interactive setup
    finished: bool = False  # a "Finished downloading ..." line

    @property
    def last_line(self) -> str:
        return self.lines[-1] if self.lines else "no output"


def read_report(lines: Sequence[str]) -> ToolReport:
    report = ToolReport(lines=list(lines))
    for line in lines:
        if report.crash is None and (crash := _CRASH_RE.search(line)) is not None:
            report.crash = crash.group(0)
        elif (match := _TRACK_ERROR_RE.match(line)) is not None:
            report.track_errors.append((match["step"].strip(), match["error"].strip()))
        elif (match := _LOGIN_ERROR_RE.match(line)) is not None:
            report.login_error = report.login_error or match["error"].strip()
        elif _SETUP_ERROR_RE.match(line):
            report.setup_error = report.setup_error or line
        elif line.startswith("Config file not found"):
            report.asked_for_config = True
        elif line.startswith("Finished downloading"):
            report.finished = True
        elif _OTHER_ERROR_RE.match(line):
            report.other_errors.append(line)
    return report


_STATUS_RE = re.compile(r"status code:\s*(\d{3})(?:\s*-\s*(.*))?", re.IGNORECASE)
_BAD_STATUS_RE = re.compile(r"bad status:\s*(\d{3}.*)", re.IGNORECASE)
_THROTTLE_RE = re.compile(r"available in (\d+(?:\.\d+)?) seconds?", re.IGNORECASE)
# Go net/http and net errors (only consulted when no HTTP status is known).
_NETWORK_RE = re.compile(
    r"request failed: |dial tcp|lookup \S+|no such host|i/o timeout|timeout|timed out"
    r"|deadline exceeded|connection (?:reset|refused|aborted)|forcibly closed|actively refused"
    r"|network is unreachable|no route to host|unexpected eof|\beof\b|\btls\b|x509|certificate"
    r"|proxyconnect|wsarecv|wsasend|connectex|broken pipe|http2:",
    re.IGNORECASE,
)
_TOKEN_WRITE_RE = re.compile(
    r"failed to write token|could not create folder for cache file|failed to marshal",
    re.IGNORECASE,
)
# Which credentials a refused login used. Short: the chain keeps 120 characters of a
# message for the Wanted note, and "login failed (HTTP 403); " comes first.
_LOGIN_HINT = "check the beatport.username and beatport.password secrets"
_CONFIG_LOGIN_HINT = "check the username and password in config_file"
DEFAULT_RETRY_AFTER_S = 900.0


def _clip(text: str, limit: int = MAX_MESSAGE_CHARS) -> str:
    text = sanitize(text)
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _http(code: int, detail: str) -> str:
    return f"HTTP {code}: {_clip(detail, 120)}" if detail else f"HTTP {code}"


def _throttle_seconds(text: str) -> float:
    match = _THROTTLE_RE.search(text)
    return float(match.group(1)) if match else DEFAULT_RETRY_AFTER_S


def login_failure(error: str, *, hint: str = _LOGIN_HINT) -> AcquisitionError:
    """Map a failed login (``beatport: <error>`` before any URL, or a token refresh that
    fell back to a login) onto NotAcquirable (refused, with ``hint``: where the credentials
    came from) or AcquisitionFailed (transient)."""
    status = _STATUS_RE.search(error)
    code = int(status.group(1)) if status else None
    detail = (status.group(2) or "").strip() if status else ""
    if code is None and _TOKEN_WRITE_RE.search(error):
        return AcquisitionFailed(f"beatportdl could not save its login token: {_clip(error)}")
    if code is None and _NETWORK_RE.search(error):
        return AcquisitionFailed(f"cannot reach Beatport to log in: {_clip(error)}")
    if code == 429:
        return AcquisitionFailed(
            "Beatport rate-limited the login (HTTP 429)", retry_after=_throttle_seconds(error)
        )
    if code is not None and code >= 500:
        return AcquisitionFailed(f"Beatport could not log in ({_http(code, detail)})")
    what = _http(code, detail) if code is not None else _clip(error, 120)
    return NotAcquirable(f"login failed ({what}); {hint}")


def track_failure(
    step: str, error: str, *, quality: str, login_hint: str = _LOGIN_HINT
) -> AcquisitionError:
    """Map one ``[<url>] <step>: <error>`` line of a track that was not downloaded."""
    lower = error.lower()
    marker = "invalid token and authorization error:"
    if marker in lower:  # the token expired and logging in again failed
        return login_failure(error[lower.index(marker) + len(marker) :], hint=login_hint)
    status = _STATUS_RE.search(error)
    code = int(status.group(1)) if status else None
    detail = (status.group(2) or "").strip() if status else ""
    if code == 429:
        return AcquisitionFailed(
            "rate-limited by Beatport (HTTP 429)", retry_after=_throttle_seconds(error)
        )
    if code is not None and code >= 500:
        return AcquisitionFailed(f"Beatport server error during {step} ({_http(code, detail)})")
    bad = _BAD_STATUS_RE.search(error)
    if code is None and bad is not None:  # the file server, not the API
        return AcquisitionFailed(f"the download server answered {_clip(bad.group(1), 80)}")
    if code is None and _NETWORK_RE.search(error):
        return AcquisitionFailed(f"network error during {step}: {_clip(error)}")
    if "territory" in lower:
        return NotAcquirable(f"not available in your territory ({_http(code or 403, detail)})")
    if "quality" in lower and (code == 400 or "not available" in lower):
        return NotAcquirable(
            f'quality "{quality}" is not available for this track or your Beatport plan'
            f" ({_http(code or 400, detail)}); try a lower quality such as"
            f' "{"high" if quality == "lossless" else "medium"}"'
        )
    if code == 401:
        return NotAcquirable(f"login failed ({_http(code, detail)}); {login_hint}")
    if code == 403:
        return NotAcquirable(
            f"your Beatport plan does not allow this download ({_http(code, detail)})"
        )
    if code == 404:
        return NotAcquirable(f"not found on Beatport ({_http(code, detail)})")
    if code is not None and 400 <= code < 500:
        return NotAcquirable(f"Beatport refused {step} ({_http(code, detail)})")
    if "invalid stream quality" in lower:
        return NotAcquirable(f"Beatport offered a stream beatportdl cannot save ({_clip(error)})")
    if step == "parse url" or lower == "invalid url" or lower.startswith("invalid id"):
        return NotAcquirable(f"beatportdl did not accept the track URL ({_clip(error)})")
    return AcquisitionFailed(f"{step}: {_clip(error)}")


def setup_failure(line: str) -> NotAcquirable:
    lower = line.lower()
    if "username or password is not provided" in lower:
        return NotAcquirable(
            "beatportdl has no Beatport username or password: set the beatport.username and"
            " beatport.password secrets, or add them to config_file"
        )
    if "ffmpeg not found" in lower:
        return NotAcquirable(
            'quality "medium-hls" needs ffmpeg on PATH; install it or pick another'
        )
    return NotAcquirable(f"beatportdl rejected its config: {_clip(line)}")


def classify(
    report: ToolReport, *, quality: str, returncode: int, login_hint: str = _LOGIN_HINT
) -> AcquisitionError:
    """Why a run left no usable audio file, from its output. ``login_hint`` ends the
    message of a refused login."""
    if report.crash is not None:
        return AcquisitionFailed(f"beatportdl crashed: {_clip(report.crash)}")
    if report.setup_error is not None:
        return setup_failure(report.setup_error)
    if report.asked_for_config:
        return NotAcquirable("beatportdl did not find the hub's beatportdl-config.yml")
    if report.login_error is not None:
        return login_failure(report.login_error, hint=login_hint)
    if report.track_errors:
        step, error = report.track_errors[0]
        return track_failure(step, error, quality=quality, login_hint=login_hint)
    if report.other_errors:
        return NotAcquirable(f"beatportdl refused the run: {_clip(report.other_errors[0])}")
    if report.finished:
        return NotAcquirable(
            "beatportdl reported a download, but no audio file arrived in the hub's download"
            " directory: it read another beatportdl-config.yml (keep isolate on, or remove"
            " the one next to the beatportdl executable)"
        )
    if returncode not in (0, 1):  # 1.0.7 exits 1 after every run
        return AcquisitionFailed(
            f"beatportdl exited with status {returncode}: {_clip(report.last_line)}"
        )
    return NotAcquirable(f"beatportdl finished without an audio file ({_clip(report.last_line)})")


# --------------------------------------------------------------------------------------
# Files (blocking helpers, run in threads)
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Downloads:
    playable: list[tuple[Path, int]]  # Engine-playable suffix and not empty: (path, size)
    unplayable: list[Path]  # a download in a format Engine does not play
    empty: list[Path]


def scan_downloads(root: Path) -> Downloads:
    """Regular files below ``root`` (never symlinks), sorted by name."""
    playable: list[tuple[Path, int]] = []
    unplayable: list[Path] = []
    empty: list[Path] = []
    seen = 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in sorted(filenames):
            seen += 1
            if seen > MAX_SCANNED_FILES:
                return Downloads(playable, unplayable, empty)
            path = os.path.join(dirpath, name)
            try:
                st = os.lstat(path)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            suffix = os.path.splitext(name)[1].lower()
            if suffix in SUFFIX_TO_EXT:
                if st.st_size > 0:
                    playable.append((Path(path), st.st_size))
                else:
                    empty.append(Path(path))
            elif suffix and suffix not in _SIDE_SUFFIXES:
                unplayable.append(Path(path))
    return Downloads(playable, unplayable, empty)


def pick_download(
    files: Sequence[tuple[Path, int]], track: Track, track_id: str
) -> tuple[Path, int]:
    """``<track id>.<ext>`` (the hub's file template), else the best title match."""
    exact = [(path, size) for path, size in files if path.stem == track_id]
    if exact:
        return max(exact, key=lambda item: (item[1], os.fspath(item[0])))
    chosen = choose_file(files, track)
    return next(item for item in files if item[0] == chosen)


@dataclass(frozen=True)
class _Job:
    """One beatportdl run, as far as the resolver decided it before starting it."""

    track: Track
    track_id: str
    program: list[str]  # argv prefix
    base: str | None  # the text of config_file
    options: dict[str, str | int | bool]  # set on top of hub_options()
    quality: str  # for messages
    secrets: tuple[str, ...]  # cut out of the tool's output
    login_hint: str = _LOGIN_HINT  # where the credentials came from, for a refused login


def _write_private(path: Path, data: bytes) -> None:
    """Write ``data`` to a new file only its owner can read (where modes exist)."""
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)


def _new_download_dir(cache: AudioCacheAPI) -> Path:
    # Absolute: beatportdl runs in its job directory.
    return Path(os.path.abspath(cache.work_dir()))


def _make_job_dir(root: Path, track_id: str) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"{JOB_PREFIX}{track_id}-", dir=root))  # mode 0700


def _write_job_files(job_dir: Path, config_text: str, token_file: Path) -> bytes:
    """The per-run config and the token cache beatportdl will use; returns the seed."""
    _write_private(job_dir / CONFIG_FILENAME, config_text.encode("utf-8"))
    try:
        token = token_file.read_bytes()
    except OSError:
        token = b""
    if not token.strip() or len(token) > MAX_TOKEN_BYTES:
        token = b"{}"  # no login yet: beatportdl logs in and writes the token here
    _write_private(job_dir / TOKEN_CACHE_FILENAME, token)
    return token


def _keep_token_cache(job_dir: Path, token_file: Path, seeded: bytes) -> bool:
    """Copy a new or refreshed token back to ``token_file``. Anything that is not a JSON
    object with an access token (a write cut short by a kill) is ignored."""
    try:
        data = (job_dir / TOKEN_CACHE_FILENAME).read_bytes()
    except OSError:
        return False
    if data == seeded or len(data) > MAX_TOKEN_BYTES:
        return False
    try:
        token = json.loads(data)
    except ValueError:
        return False
    if not isinstance(token, dict) or not isinstance(token.get("access_token"), str):
        return False
    if not token["access_token"]:
        return False
    token_file.parent.mkdir(parents=True, exist_ok=True)
    part = token_file.with_name(f".{token_file.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        _write_private(part, data)
        os.replace(part, token_file)
    finally:
        with contextlib.suppress(OSError):
            part.unlink()
    return True


def _read_base_config(path: Path) -> str:
    """The user's config_file as text; ``ValueError`` with a reason when it is unusable."""
    try:
        with path.open("rb") as fh:
            data = fh.read(MAX_CONFIG_BYTES + 1)
    except OSError as exc:
        raise ValueError(f"cannot be read ({type(exc).__name__}: {exc.strerror or exc})") from None
    if len(data) > MAX_CONFIG_BYTES:
        raise ValueError(f"is larger than {MAX_CONFIG_BYTES} bytes")
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("is not UTF-8 text") from None


def _remove_tree(path: Path) -> bool:
    """Remove ``path``; True when it is gone. A process that was just killed may hold a
    file open for a moment longer (Windows)."""
    for delay in (0.0, 0.1, 0.3, 1.0):
        if delay:
            time.sleep(delay)
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.lexists(path):
            return True
    return False


def _clean_job_root(root: Path) -> None:
    """Remove job directories an earlier process left (their configs hold the password)."""
    root.mkdir(parents=True, exist_ok=True)
    for entry in root.iterdir():
        if entry.name.startswith(JOB_PREFIX) and entry.is_dir() and not entry.is_symlink():
            _remove_tree(entry)


def _child_env() -> dict[str, str]:
    env = dict(os.environ)
    env["NO_COLOR"] = "1"  # fatih/color: plain text, whatever the terminal
    return env


def _redactor(values: Sequence[str]) -> Callable[[str], str]:
    """Cuts the given secret values (and their cleaned forms) out of a text."""
    secrets: set[str] = set()
    for value in values:
        parts = [value, sanitize(value)]
        if "://" in value:  # a proxy URL: also its user name and password alone
            with contextlib.suppress(ValueError):
                split = urlsplit(value)
                parts += [split.username or "", split.password or ""]
        secrets.update(p for p in parts if len(p) >= MIN_REDACTED_LEN)
    ordered = sorted(secrets, key=len, reverse=True)

    def redact(text: str) -> str:
        for secret in ordered:
            text = text.replace(secret, "***")
        return text

    return redact


# --------------------------------------------------------------------------------------
# The resolver
# --------------------------------------------------------------------------------------


class BeatportDlResolver(BaseResolver):
    """Acquires Beatport tracks (``beatport:<track id>``) with beatportdl into the shared
    audio cache, and other providers' tracks through their ISRC's Beatport match. One
    download per track at a time: concurrent ``prepare()`` calls for the same track share
    it."""

    id = RESOLVER_ID
    config_model = BeatportDlSettings
    # Optional class attribute the resolver chain reads (see hub/resolve/chain.py): the
    # account is the Beatport provider's, beatport.username / beatport.password.
    secrets_namespace: ClassVar[str] = BEATPORT_PROVIDER
    # Tunables; class attributes so the entry point keeps its no-argument constructor.
    isrc_lookup_timeout_s: ClassVar[float] = 20.0  # the catalog filter, then a search
    max_match_downloads: ClassVar[int] = 2  # confident matches tried when one is refused

    def __init__(self) -> None:
        super().__init__()
        self._settings = BeatportDlSettings()
        self._prepares: dict[str, asyncio.Task[None]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._slots: asyncio.Semaphore | None = None
        self._copy_lock = asyncio.Lock()
        self._running = 0  # beatportdl processes running now
        self._reported: set[str] = set()
        self._negatives: dict[str, NegativeCache] = {}

    @property
    def settings(self) -> BeatportDlSettings:
        return self._settings

    @property
    def _jobs_root(self) -> Path:
        work_dir = self._settings.work_dir
        return work_dir.expanduser() if work_dir is not None else self.ctx.data_dir / "jobs"

    @property
    def _bin_dir(self) -> Path:
        return self.ctx.data_dir / "bin"

    @property
    def _token_file(self) -> Path:
        return self.ctx.data_dir / TOKEN_CACHE_FILENAME

    def handles(self, track: Track) -> bool:
        return (
            track.provider == BEATPORT_PROVIDER or self._matches(track) or self._text_matches(track)
        )

    def is_fallback(self, track: Track) -> bool:
        return track.provider == YOUTUBE_PROVIDER

    def stream_hint(self, track: Track) -> StreamHint | None:
        quality = self._settings.quality
        if quality is None and self._settings.config_file is not None:
            return None  # config_file's quality, unknown until it is read
        kbps = QUALITY_KBPS.get(quality or DEFAULT_QUALITY)
        return StreamHint("flac") if kbps is None else StreamHint("aac", kbps)

    def _text_matches(self, track: Track) -> bool:
        """Whether ``track`` goes through text matching (a YouTube fallback)."""
        return self._settings.match_youtube and track.provider == YOUTUBE_PROVIDER

    def _matches(self, track: Track) -> bool:
        """Whether ``track`` goes through ISRC matching."""
        settings = self._settings
        return (
            settings.match_isrc
            and track.provider != BEATPORT_PROVIDER
            and track.provider in settings.match_providers
            and normalize_isrc(track.isrc) is not None
        )

    async def start(self, ctx: ResolverContext) -> None:
        await super().start(ctx)
        self._settings = coerce_settings(ctx.settings)
        self._slots = asyncio.Semaphore(self._settings.max_parallel)
        await asyncio.to_thread(_clean_job_root, self._jobs_root)
        try:
            program = await asyncio.to_thread(find_program, self._settings.binary)
        except ProgramNotFound as exc:
            self._report("program", str(exc))
        else:
            ctx.log.info("beatportdl: using %s", " ".join(program))
        if ctx.audio_cache is None:
            ctx.log.warning("no audio cache available; beatportdl cannot store downloads")

    async def stop(self) -> None:
        tasks = [task for task in self._tasks if not task.done()]
        for task in tasks:
            task.cancel()  # run_command kills the process tree on cancellation
        if tasks:
            await asyncio.wait(tasks, timeout=STOP_TIMEOUT_S)

    async def resolve(self, track: Track) -> AudioSource | None:
        return None  # the cache resolver serves what prepare() stored

    # -- background acquisition ----------------------------------------------------------

    async def prepare(self, track: Track) -> None:
        if track.provider != BEATPORT_PROVIDER:
            if self._matches(track):
                await self._prepare_match(track)
                return
            if self._text_matches(track):
                await self._prepare_text_match(track)
                return
            raise NotAcquirable(f"{sanitize(track.ref, max_len=80)} is not a Beatport track")
        track_id = beatport_track_id(track)
        cache = self.ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        ref = track.ref
        task = self._prepares.get(ref)
        if task is None:
            task = self._spawn(self._prepare_once(track, track_id, cache), f"beatportdl-{track_id}")
            self._prepares[ref] = task
            task.add_done_callback(functools.partial(_forget, self._prepares, ref))
        # Shielded: one caller giving up must not cancel the download the others wait for.
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if task.cancelled() and (current is None or not current.cancelling()):
                raise AcquisitionFailed("download cancelled (resolver stopping)") from None
            raise

    async def _prepare_once(self, track: Track, track_id: str, cache: AudioCacheAPI) -> None:
        if self._slots is None:
            raise RuntimeError("beatportdl resolver used before start()")
        async with self._slots:
            if await cache.lookup(track.ref) is not None:
                return
            username, password = await self._credentials()
            base = await self._base_config()
            if base is None and (username is None or password is None):
                raise self._report(
                    "credentials",
                    "no Beatport credentials: set beatport.username and beatport.password,"
                    " shared with the Beatport provider (hub secrets set beatport.username,"
                    " or the environment variables BEATPORT_USERNAME and BEATPORT_PASSWORD);"
                    " or set config_file",
                )
            program = await self._program()
            settings = self._settings
            options: dict[str, str | int | bool] = {}
            if settings.quality is not None or base is None:
                options["quality"] = settings.quality or DEFAULT_QUALITY
            if username is not None:
                options["username"] = username
            if password is not None:
                options["password"] = password
            if settings.proxy:
                options["proxy"] = settings.proxy
            job = _Job(
                track=track,
                track_id=track_id,
                program=program,
                base=base,
                options=options,
                quality=settings.quality or base_quality(base) or DEFAULT_QUALITY,
                secrets=tuple(v for v in (username, password, settings.proxy) if v),
                # No secret at all: config_file holds both (else the check above raised).
                login_hint=(
                    _CONFIG_LOGIN_HINT if username is None and password is None else _LOGIN_HINT
                ),
            )
            self._running += 1
            try:
                await self._run(job, cache)
            finally:
                self._running -= 1

    async def _run(self, job: _Job, cache: AudioCacheAPI) -> None:
        log = self.ctx.log
        timeout = self._settings.timeout_s
        ref = job.track.ref
        try:
            download_dir = await asyncio.to_thread(_new_download_dir, cache)
        except OSError as exc:
            raise AcquisitionFailed(f"cannot create a download directory: {exc}") from None
        job_dir: Path | None = None
        try:
            options = {**hub_options(download_dir), **job.options}
            try:
                config_text = build_config(options, job.base)
            except ValueError as exc:
                raise NotAcquirable(f"cannot write the beatportdl config: {exc}") from None
            try:
                job_dir = await asyncio.to_thread(_make_job_dir, self._jobs_root, job.track_id)
                seeded = await asyncio.to_thread(
                    _write_job_files, job_dir, config_text, self._token_file
                )
            except OSError as exc:
                raise AcquisitionFailed(f"cannot prepare the beatportdl run: {exc}") from None
            argv = [*job.program, track_url(job.track, job.track_id)]
            log.info("beatportdl: downloading %s (quality %s)", ref, job.quality)
            started = time.monotonic()
            try:
                result = await run_command(
                    argv,
                    cwd=job_dir,
                    env=_child_env(),
                    timeout=timeout,
                    tail_bytes=OUTPUT_TAIL_BYTES,
                )
            except AcquisitionFailed:  # run_command's timeout; the process tree is gone
                raise AcquisitionFailed(
                    f"timeout: beatportdl did not finish within {timeout:g} s"
                ) from None
            except OSError as exc:
                hint = ""
                if Path(job.program[0]).parent == self._bin_dir:
                    hint = " (the private copy: if that filesystem is noexec, set isolate = false)"
                raise self._report("exec", f"cannot run {job.program[0]}: {exc}{hint}") from None
            finally:
                await self._save_token(job_dir, seeded)
            lines = output_lines(
                result.stdout_tail, result.stderr_tail, redact=_redactor(job.secrets)
            )
            log.debug(
                "beatportdl: %s exited with status %d:\n%s",
                ref,
                result.returncode,
                "\n".join(lines[-40:]),
            )
            report = read_report(lines)
            if report.crash is not None:  # whatever it left may be cut short
                raise classify(
                    report,
                    quality=job.quality,
                    returncode=result.returncode,
                    login_hint=job.login_hint,
                )
            cached = await self._store(job, cache, download_dir, report, result)
            log.info(
                "beatportdl: cached %s (%s, %.1f MB) in %.1f s",
                ref,
                cached.ext,
                cached.size / 1e6,
                time.monotonic() - started,
            )
        finally:
            await self._remove(job_dir, download_dir)

    async def _store(
        self,
        job: _Job,
        cache: AudioCacheAPI,
        download_dir: Path,
        report: ToolReport,
        result: CommandResult,
    ) -> CachedAudio:
        found = await asyncio.to_thread(scan_downloads, download_dir)
        if not found.playable:
            if found.unplayable:
                suffix = found.unplayable[0].suffix.lower()
                raise NotAcquirable(
                    f"beatportdl produced a {suffix} file, which Engine cannot play; set"
                    ' quality to "lossless" (FLAC) or "high" / "medium" (AAC in M4A)'
                )
            if found.empty:
                raise AcquisitionFailed("beatportdl left an empty file")
            raise classify(
                report,
                quality=job.quality,
                returncode=result.returncode,
                login_hint=job.login_hint,
            )
        chosen, size = pick_download(found.playable, job.track, job.track_id)
        ext = SUFFIX_TO_EXT[chosen.suffix.lower()]
        if size > MAX_FILE_SIZE:
            raise NotAcquirable(
                f"the download is {size} bytes, above the {MAX_FILE_SIZE}-byte limit"
            )
        if await asyncio.to_thread(probe_audio, chosen, ext) is None:
            raise AcquisitionFailed(f"beatportdl's {ext} file does not parse as audio")
        for step, error in report.track_errors:  # e.g. tagging failed after the download
            self.ctx.log.info(
                "beatportdl: %s: %s: %s (the file is kept)", job.track.ref, step, error
            )
        return await cache.store(
            job.track.ref,
            chosen,
            ext=ext,
            source=f"beatportdl:{job.track_id}",
            via=self.id,
            meta=job.track,
        )

    # -- ISRC matching (bpmatch.py) ------------------------------------------------------

    async def _prepare_match(self, track: Track) -> None:
        """Find ``track``'s recording on Beatport by its ISRC, download the best confident
        match and link it to ``track``."""
        ctx = self.ctx
        cache = ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        if await cache.lookup(track.ref) is not None:
            return
        isrc = normalize_isrc(track.isrc)
        if isrc is None:
            raise NotAcquirable("no ISRC to look up on Beatport")
        username, password = await self._credentials()
        if (username is None or password is None) and await self._base_config() is None:
            # Not worth a warning: ytmatch takes such tracks without it.
            raise NotAcquirable(
                "no Beatport credentials for the ISRC match (beatport.username and"
                " beatport.password)"
            )
        settings = self._settings
        matcher = matcher_settings(
            settings.match_min_confidence, settings.match_duration_tolerance_s
        )
        negative = self._negative_cache()
        ttl = settings.match_negative_ttl_s
        key = fingerprint(track, matcher)
        note = await negative.get(track.ref, key, ttl)
        if note is not None:
            raise NotAcquirable(note)

        found = await lookup_isrc(ctx.call_provider, isrc, timeout_s=self.isrc_lookup_timeout_s)
        scored = score_isrc_matches(track, found, matcher)
        ranked = rank_isrc_matches(scored, matcher)
        if not ranked:
            note = describe_isrc_miss(isrc, scored)
            ctx.log.info("beatportdl: %s: %s", track.ref, note)
            await negative.put(track.ref, key, note, ttl)
            raise NotAcquirable(note)
        # Beatport's BPM and key go on the track's rows now, downloaded or not.
        await self._report_match(track, ranked[0][1])
        refused: list[str] = []
        for match, bp in ranked[: self.max_match_downloads]:
            try:
                await self._acquire_match(track, bp, match)
            except NotAcquirable as exc:
                # Another release of the recording may be on the plan.
                ctx.log.info("beatportdl: %s: %s unusable: %s", track.ref, bp.ref, exc)
                refused.append(f"{bp.key}: {exc}")
                continue
            await negative.drop(track.ref)
            return
        # Not remembered: a refused download (plan, territory, login) is no "no match".
        raise NotAcquirable(
            sanitize(f"Beatport match not downloadable ({'; '.join(refused)})", max_len=500)
        )

    async def _prepare_text_match(self, track: Track) -> None:
        """A YouTube track's recording on Beatport, found by artists, title and mix (YouTube
        has no ISRC) and verified with ``match_text_min_confidence``; downloaded and linked
        like an ISRC match."""
        ctx = self.ctx
        cache = ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        if await cache.lookup(track.ref) is not None:
            return
        if not track.duration_ms:
            raise NotAcquirable("no length to match the Beatport search on")
        query = text_query(track)
        if not query:
            raise NotAcquirable("no artist and title to search Beatport for")
        username, password = await self._credentials()
        if (username is None or password is None) and await self._base_config() is None:
            raise NotAcquirable(
                "no Beatport credentials for the Beatport search (beatport.username and"
                " beatport.password)"
            )
        settings = self._settings
        matcher = matcher_settings(
            settings.match_text_min_confidence, settings.match_duration_tolerance_s
        )
        negative = self._negative_cache(TEXT_NEGATIVE_FILENAME)
        ttl = settings.match_negative_ttl_s
        key = fingerprint(track, matcher)
        note = await negative.get(track.ref, key, ttl)
        if note is not None:
            raise NotAcquirable(note)
        found = await search_beatport(
            ctx.call_provider, query, timeout_s=self.isrc_lookup_timeout_s
        )
        scored = score_text_matches(track, found, matcher)
        ranked = rank_isrc_matches(scored, matcher)
        if not ranked:
            note = describe_text_miss(scored)
            ctx.log.info("beatportdl: %s: %s", track.ref, note)
            await negative.put(track.ref, key, note, ttl)
            raise NotAcquirable(note)
        refused: list[str] = []
        for match, bp in ranked[: self.max_match_downloads]:
            try:
                await self._acquire_match(track, bp, match)
            except NotAcquirable as exc:
                ctx.log.info("beatportdl: %s: %s unusable: %s", track.ref, bp.ref, exc)
                refused.append(f"{bp.key}: {exc}")
                continue
            await negative.drop(track.ref)
            return
        raise NotAcquirable(
            sanitize(f"Beatport match not downloadable ({'; '.join(refused)})", max_len=500)
        )

    async def _report_match(self, track: Track, bp: Track) -> None:
        report = self.ctx.report_metadata
        if report is not None and track.ref != bp.ref:
            await report(track.ref, bp)

    async def _acquire_match(self, track: Track, bp: Track, match: MatchScore) -> None:
        cache = self.ctx.audio_cache
        assert cache is not None
        cached = await cache.info(bp.ref)
        if cached is None:
            await self.prepare(bp)  # joins a download of bp already under way
            cached = await cache.info(bp.ref)
            if cached is None:
                raise AcquisitionFailed(f"{bp.ref} was downloaded but is not in the cache")
        try:
            await cache.link(track.ref, cached.sha256, via=self.id, confidence=match.confidence)
        except ValueError as exc:  # evicted the moment it was stored
            raise AcquisitionFailed(f"the downloaded audio vanished before linking: {exc}") from exc
        self.ctx.log.info(
            "beatportdl: %s -> %s by %s (%.2f)",
            track.ref,
            bp.ref,
            f"ISRC {track.isrc}" if track.isrc else "artist, title and length",
            match.confidence,
        )

    def _negative_cache(self, filename: str = ISRC_NEGATIVE_FILENAME) -> NegativeCache:
        cache = self._negatives.get(filename)
        if cache is None:
            ctx = self.ctx
            cache = self._negatives[filename] = NegativeCache(
                ctx.data_dir / filename, ctx.clock, ctx.log
            )
        return cache

    # -- helpers ---------------------------------------------------------------------------

    async def _credentials(self) -> tuple[str | None, str | None]:
        """The username and password from the secrets store: ``beatport.<name>`` (the view
        the chain builds from ``secrets_namespace``)."""
        secrets = self.ctx.secrets
        if secrets is None:
            return None, None
        try:
            username = await secrets.get("username")
            password = await secrets.get("password")
        except Exception as exc:
            raise AcquisitionFailed(
                f"cannot read the Beatport credentials from the secrets store"
                f" ({type(exc).__name__})"
            ) from None
        return username or None, password or None

    async def _base_config(self) -> str | None:
        path = self._settings.config_file
        if path is None:
            return None
        path = path.expanduser()
        try:
            return await asyncio.to_thread(_read_base_config, path)
        except ValueError as exc:
            raise self._report("config_file", f"config_file {path} {exc}") from None

    async def _program(self) -> list[str]:
        try:
            program = await asyncio.to_thread(find_program, self._settings.binary)
        except ProgramNotFound as exc:
            raise self._report("program", str(exc)) from None
        if not self._settings.isolate or len(program) != 1:
            return program
        async with self._copy_lock:
            try:
                copy = await asyncio.to_thread(
                    private_copy, program[0], self._bin_dir, refresh=self._running == 0
                )
            except OSError as exc:
                raise AcquisitionFailed(
                    f"cannot copy {program[0]} into {self._bin_dir}: {exc}"
                ) from None
        return [copy]

    async def _save_token(self, job_dir: Path, seeded: bytes) -> None:
        try:
            if await asyncio.to_thread(_keep_token_cache, job_dir, self._token_file, seeded):
                self.ctx.log.debug("beatportdl: kept its new login token")
        except OSError as exc:
            self.ctx.log.warning("beatportdl: could not keep its login token: %s", exc)

    async def _remove(self, job_dir: Path | None, download_dir: Path) -> None:
        # Even if this await is cancelled, the threads finish the removal.
        if job_dir is not None and not await asyncio.to_thread(_remove_tree, job_dir):
            self.ctx.log.warning(
                "beatportdl: could not remove %s (it holds a config with the password);"
                " it is removed at the next start",
                job_dir,
            )
        await asyncio.to_thread(_remove_tree, download_dir)

    def _report(self, key: str, message: str) -> NotAcquirable:
        """A configuration problem: logged once, raised as NotAcquirable every time."""
        if key not in self._reported:
            self._reported.add(key)
            self.ctx.log.warning("[resolvers.beatportdl] %s", message)
        return NotAcquirable(message)

    # -- tasks -----------------------------------------------------------------------------

    def _spawn(self, coro: Coroutine[Any, Any, T], name: str) -> asyncio.Task[T]:
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        # Retrieved here so an outcome nobody awaited any more is not reported as lost.
        exc = task.exception()
        if exc is not None and self._ctx is not None:
            self.ctx.log.debug("beatportdl: task %s ended with %r", task.get_name(), exc)


def _forget(registry: dict[str, asyncio.Task[Any]], ref: str, task: asyncio.Task[Any]) -> None:
    if registry.get(ref) is task:
        del registry[ref]
