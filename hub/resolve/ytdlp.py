"""yt-dlp resolver: acquires audio for YouTube tracks in the background (phase 2).

``prepare()`` downloads the audio of ``track.key`` (a video id) with yt-dlp in the format
YouTube delivers it: AAC in M4A (itag 140, about 128 kbps) is preferred over WebM/Opus and
kept as it is. Only a video without any format Engine plays (Opus only) is transcoded with
ffmpeg to the configured format. yt-dlp's own fixup of a DASH M4A is a remux (``-c copy``),
never a re-encode. The file is verified and stored in the shared audio cache under the
track's ref, named and tagged with the video's own title and artists. The ``cache`` resolver serves it from then on. ``download_youtube_audio`` is also used
by the ``ytmatch`` resolver, which downloads the YouTube match of a Spotify or Beatport
track.

yt-dlp is synchronous and changes often: it only ever runs through ``ctx.run_sync`` with a
hard timeout, YouTube needs the yt-dlp-ejs challenge solver plus a JavaScript runtime
(deno or node), and every yt-dlp error is mapped onto ``NotAcquirable`` (permanent: video
unavailable, private, too large, no playable format) or ``AcquisitionFailed`` (transient).

One download is two steps inside one worker-thread call: extract the video's info and let
yt-dlp pick a format (``settings.format``); check the pick (audio only, not live, under the
size cap, playable or transcodable); then download it, with yt-dlp's FFmpegExtractAudio
post-processor added only when the pick is not a format Engine plays.

Eager mode (``settings.eager``, off by default) answers a GetTrack miss within a small
budget: extract the formats only, pick an AAC/M4A stream whose exact size YouTube states,
begin a progressive cache fill of exactly that size and stream it in sequential Range
requests in the background. Engine gets the exact ``file_size`` at once and the HTTP
handler waits on the fill.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import logging
import math
import os
import re
import shutil
import tempfile
import threading
import traceback
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, TypeVar

import httpx
import mutagen
from pydantic import BaseModel, ConfigDict, Field

from hub.core.models import Track
from hub.core.text import sanitize
from hub.providers.base import SyncRunner
from hub.resolve.base import (
    MAX_FILE_SIZE,
    SUFFIX_TO_EXT,
    AcquisitionError,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioExt,
    AudioSource,
    BaseResolver,
    FillHandle,
    NotAcquirable,
    ResolverContext,
    StreamHint,
)

T = TypeVar("T")

YOUTUBE_PROVIDER = "youtube"
WATCH_URL = "https://www.youtube.com/watch?v="
VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")

# Eager fills fetch the stream in sequential ranges of at most this many bytes: googlevideo
# throttles larger requests (yt-dlp itself downloads YouTube DASH audio in 10 MiB chunks).
EAGER_RANGE_BYTES = 10_000_000
EAGER_RANGE_ATTEMPTS = 3
# Part of the eager budget kept for begin_fill() and lookup() once the extraction is done.
EAGER_RESERVE_S = 0.25
STOP_TIMEOUT_S = 5.0
# yt-dlp's size estimate (bitrate x duration) can be off; only clearly oversized picks are
# refused before downloading. The finished file is checked exactly.
APPROX_SIZE_SLACK = 1.2

CHALLENGE_HINT = (
    "update yt-dlp and yt-dlp-ejs, and install a JavaScript runtime (deno or node) on PATH"
)

_JS_RUNTIME_EXECUTABLES = {"deno": "deno", "node": "node", "bun": "bun", "quickjs": "qjs"}
_LIVE_STATES = frozenset({"is_live", "is_upcoming", "post_live"})
_TEMP_SUFFIXES = (".part", ".ytdl", ".temp", ".tmp")
# Audio codecs (yt-dlp acodec prefixes) Engine plays in each container; () accepts any.
_ENGINE_CODECS: dict[str, tuple[str, ...]] = {
    "m4a": ("mp4a", "aac"),
    "mp3": ("mp3",),
    "ogg": ("vorbis",),
    "flac": (),
    "wav": (),
    "aiff": (),
}


class YtDlpSettings(BaseModel):
    """The ``[resolvers.ytdlp]`` section. ``ytmatch`` embeds one for its downloads."""

    model_config = ConfigDict(extra="forbid")

    # Stereo AAC in M4A first: Engine plays it without transcoding. YouTube also offers 5.1
    # AAC, AC-3 and E-AC-3 (unwanted on a DJ deck) and Opus/WebM (not playable: transcoded).
    # Only audio-only formats are ever downloaded, whatever this selects.
    format: str = (
        "bestaudio[ext=m4a][acodec^=mp4a][audio_channels<=?2]"
        "/bestaudio[acodec^=mp4a][audio_channels<=?2]"
        "/bestaudio[audio_channels<=?2]/bestaudio"
    )
    transcode_to: Literal["m4a", "mp3"] = "m4a"  # when the download is not Engine-playable
    mp3_quality: str = "0"  # LAME VBR quality for mp3 transcodes (0 = best), or kbps
    m4a_quality: str = "192"  # AAC bitrate in kbps for m4a transcodes
    ffmpeg_location: str | None = None  # None: ffmpeg on PATH
    # Challenge solver runtimes, by name ("deno", "node", "bun", "quickjs") or "name:path".
    # Only the ones actually found are passed to yt-dlp.
    js_runtimes: list[str] = Field(default_factory=lambda: ["deno", "node"])
    # yt-dlp may fetch the challenge solver from GitHub or npm ("ejs:github", "ejs:npm")
    # when yt-dlp-ejs is missing. Off: that is code from the network.
    remote_components: list[str] = Field(default_factory=list)
    timeout_s: float = Field(default=300.0, gt=0)  # whole download, including any transcode
    socket_timeout_s: float = Field(default=20.0, gt=0)
    retries: int = Field(default=3, ge=0)
    fragment_retries: int = Field(default=3, ge=0)
    force_ipv4: bool = False
    cookies_file: Path | None = None  # Netscape cookies.txt for age-restricted videos
    max_filesize: int = Field(default=MAX_FILE_SIZE, gt=0)  # capped at MAX_FILE_SIZE
    # Eager mode: progressive fills started at GetTrack time (see YtDlpResolver.eager).
    eager: bool = False
    eager_budget_s: float = Field(default=3.0, gt=0)
    # Stream on load announces a size from the track's length at this bitrate (YouTube's
    # AAC, itag 140, runs at about 128 to 130 kbps), times [resolve] stream_margin.
    stream_max_kbps: float = Field(default=130.0, gt=0)


@dataclass(frozen=True)
class AcquiredFile:
    path: Path  # inside the out_dir given to download_youtube_audio
    ext: AudioExt
    size: int
    duration_s: float | None
    format_id: str | None
    codec: str | None
    abr_kbps: float | None
    transcoded: bool


@dataclass(frozen=True)
class EagerFormat:
    """An AAC/M4A stream whose exact byte size YouTube states, for a progressive fill."""

    format_id: str
    url: str
    size: int
    http_headers: dict[str, str]
    acodec: str | None
    abr_kbps: float | None


# --------------------------------------------------------------------------------------
# Pure helpers
# --------------------------------------------------------------------------------------


def is_video_id(value: object) -> bool:
    return isinstance(value, str) and VIDEO_ID_RE.match(value) is not None


def coerce_settings(value: Any) -> YtDlpSettings:
    """``ctx.settings`` as YtDlpSettings: None gives the defaults, a raw table is validated."""
    if value is None:
        return YtDlpSettings()
    if isinstance(value, YtDlpSettings):
        return value
    if isinstance(value, BaseModel):
        value = value.model_dump()
    if isinstance(value, Mapping):
        return YtDlpSettings.model_validate(dict(value))
    raise TypeError(f"[resolvers.ytdlp] must be a table, not {type(value).__name__}")


def size_cap(settings: YtDlpSettings) -> int:
    return min(settings.max_filesize, MAX_FILE_SIZE)


def engine_audio_ext(ext: str | None, acodec: str | None = None) -> AudioExt | None:
    """The AudioExt Engine plays for a file of this extension and audio codec, or None
    (Opus/WebM, AC-3 or E-AC-3 in M4A, raw ADTS ``.aac``, no audio at all, ...)."""
    if not ext:
        return None
    suffix = ext.lower().lstrip(".")
    if suffix == "aac":
        return None  # raw ADTS: needs an MP4 container before Engine gets it as audio/mp4
    mapped = SUFFIX_TO_EXT.get("." + suffix)
    if mapped is None:
        return None
    codec = (acodec or "").lower()
    if codec == "none":
        return None
    allowed = _ENGINE_CODECS.get(mapped, ())
    if codec and allowed and not codec.startswith(allowed):
        return None
    return mapped


def find_js_runtimes(
    names: Sequence[str], *, which: Callable[[str], str | None] | None = None
) -> dict[str, dict[str, str]]:
    """yt-dlp's ``js_runtimes`` option for the runtimes in ``names`` that exist.

    Entries are runtime names or ``"name:path"``. Each runtime found is passed with its
    absolute path, because yt-dlp's own lookup also searches the current directory on
    Windows.
    """
    which = which or shutil.which
    found: dict[str, dict[str, str]] = {}
    for entry in names:
        name, sep, path = entry.strip().partition(":")
        name = name.strip().lower()
        executable = _JS_RUNTIME_EXECUTABLES.get(name)
        if executable is None or name in found:
            continue
        location = which(path.strip() if sep and path.strip() else executable)
        if location:
            found[name] = {"path": location}
    return found


def build_ydl_params(
    settings: YtDlpSettings,
    *,
    logger: Any,
    out_dir: Path | None = None,
    js_runtimes: Mapping[str, Mapping[str, str]] | None = None,
    cookies: str | None = None,
    cache_dir: Path | None = None,
    hook: Callable[[Mapping[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """The YoutubeDL options for one call. ``out_dir`` None: extraction only.

    ``cookies`` is the text of ``settings.cookies_file``. It is handed over as a stream so
    yt-dlp never writes the jar back into the user's file (two downloads at once would race).
    """
    if js_runtimes is None:
        js_runtimes = find_js_runtimes(settings.js_runtimes)
    params: dict[str, Any] = {
        "format": settings.format,
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "color": "no_color",
        "logger": logger,
        "socket_timeout": settings.socket_timeout_s,
        "retries": settings.retries,
        "fragment_retries": settings.fragment_retries,
        "max_filesize": size_cap(settings),
        "overwrites": True,
        "continuedl": False,
        "updatetime": False,
        "cachedir": os.fspath(cache_dir) if cache_dir is not None else False,
        "js_runtimes": {name: dict(config) for name, config in js_runtimes.items()},
        "remote_components": list(settings.remote_components),
    }
    if out_dir is None:
        params["skip_download"] = True
    else:
        # A literal "%" in the directory would read as a template field.
        directory = os.fspath(out_dir).replace("%", "%%")
        params["outtmpl"] = {"default": os.path.join(directory, "%(id)s.%(ext)s")}
    if settings.force_ipv4:
        params["source_address"] = "0.0.0.0"
    if cookies is not None:
        params["cookiefile"] = io.StringIO(cookies)
    if settings.ffmpeg_location:
        params["ffmpeg_location"] = settings.ffmpeg_location
    if hook is not None:
        params["progress_hooks"] = [hook]
        params["postprocessor_hooks"] = [hook]
    return params


def pick_eager_format(
    info: Mapping[str, Any], *, max_size: int = MAX_FILE_SIZE
) -> EagerFormat | None:
    """The best stereo AAC/M4A audio-only stream whose exact size is known, or None.

    Only ``filesize`` (YouTube's contentLength) counts, never ``filesize_approx``: Engine is
    promised exactly that many bytes. Live and upcoming videos never qualify.
    """
    if info.get("is_live") or info.get("live_status") in _LIVE_STATES:
        return None
    formats = info.get("formats")
    if not isinstance(formats, Sequence):
        return None
    best: tuple[tuple[bool, bool, int], Mapping[str, Any]] | None = None
    for index, fmt in enumerate(formats):
        if not isinstance(fmt, Mapping) or not _eager_eligible(fmt, max_size):
            continue
        channels = fmt.get("audio_channels")
        stereo = not isinstance(channels, int) or channels <= 2
        drc = "drc" in f"{fmt.get('format_id')} {fmt.get('format_note')}".lower()
        rank = (stereo, not drc, index)  # yt-dlp lists formats worst first
        if best is None or rank > best[0]:
            best = (rank, fmt)
    if best is None:
        return None
    fmt = best[1]
    return EagerFormat(
        format_id=str(fmt["format_id"]),
        url=str(fmt["url"]),
        size=int(fmt["filesize"]),
        http_headers=_str_headers(fmt.get("http_headers")),
        acodec=_str_or_none(fmt.get("acodec")),
        abr_kbps=_positive(fmt.get("abr")),
    )


def _eager_eligible(fmt: Mapping[str, Any], max_size: int) -> bool:
    size = fmt.get("filesize")
    url = fmt.get("url")
    acodec = str(fmt.get("acodec") or "").lower()
    return (
        fmt.get("vcodec") == "none"
        and acodec.startswith("mp4a")
        and engine_audio_ext(_str_or_none(fmt.get("ext")), acodec) == "m4a"
        and fmt.get("protocol") in ("https", "http")
        and not fmt.get("has_drm")
        and fmt.get("format_id") is not None
        and isinstance(url, str)
        and url.startswith(("https://", "http://"))
        and isinstance(size, int)
        and not isinstance(size, bool)
        and 0 < size <= max_size
    )


# --------------------------------------------------------------------------------------
# Error mapping
# --------------------------------------------------------------------------------------

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_URL_QUERY_RE = re.compile(r"(https?://[^\s?#\"'<>]+)[?#][^\s\"'<>]*")
_LEVEL_PREFIX_RE = re.compile(r"^(?:ERROR|WARNING):\s*")


def redact(text: str) -> str:
    """Strip terminal colours and URL query strings (signed stream URLs carry tokens)."""
    return _URL_QUERY_RE.sub(r"\1?…", _ANSI_RE.sub("", text))


def _first_line(text: str, limit: int = 300) -> str:
    for line in text.splitlines():
        line = _LEVEL_PREFIX_RE.sub("", line.strip())
        if line:
            return sanitize(line, max_len=limit)
    return ""


@dataclass(frozen=True)
class ErrorRule:
    pattern: re.Pattern[str]
    permanent: bool  # NotAcquirable when True, else AcquisitionFailed
    reason: str
    retry_after: float | None = None


def _rule(
    pattern: str, permanent: bool, reason: str, retry_after: float | None = None
) -> ErrorRule:
    return ErrorRule(re.compile(pattern, re.IGNORECASE), permanent, reason, retry_after)


_NO_FORMAT = "no audio-only format matches settings.format"
_AGE_RESTRICTED = "age-restricted video"

# Checked in order; the first match wins. Transient causes come first, because YouTube wraps
# some of them in permanent-sounding text ("Video unavailable. This content isn't available,
# try again later").
ERROR_RULES: tuple[ErrorRule, ...] = (
    _rule(
        r"content isn.t available, try again later|rate-limited by youtube",
        False,
        "YouTube rate-limited this session",
        3600.0,
    ),
    _rule(r"\b429\b|too many requests", False, "rate limited by YouTube (HTTP 429)", 900.0),
    _rule(
        r"not a bot|ip is likely being blocked|captcha",
        False,
        "YouTube is blocking this host (bot check); wait, or set cookies_file",
        3600.0,
    ),
    _rule(
        r"signature solving|n challenge solving|challenge solver|js challenge"
        r"|javascript runtime|\bnsig\b|signature extraction|unable to extract (?:signature|sig function|n function)",
        False,
        f"YouTube signature/n challenge failed; {CHALLENGE_HINT}",
    ),
    _rule(r"failed to load cookies|cookieloaderror", False, "cookies_file could not be loaded"),
    _rule(r"timed? ?out|timeout", False, "network timeout"),
    _rule(
        r"connection ?(?:reset|aborted|refused)|reset by peer|remote ?disconnected"
        r"|remote end closed|broken ?pipe|incomplete ?read|eof occurred|unable to connect to proxy"
        r"|network is unreachable|no route to host|name or service not known|name resolution"
        r"|getaddrinfo|failed to resolve|\b(?:errno|winerror) (?:104|10053|10054|10060|10061|11001)\b"
        r"|\bssl|certificate verify|transporterror",
        False,
        "network error",
    ),
    # A 403 on the stream usually means an unsolved n challenge or a missing PO token.
    _rule(
        r"http error 403|forbidden",
        False,
        f"YouTube refused the stream (HTTP 403); {CHALLENGE_HINT}",
    ),
    _rule(
        r"unable to download (?:webpage|api page|json|video data|player)|unable to extract"
        r"|http error 5\d\d|internal server error|bad gateway|service unavailable|gateway time",
        False,
        "YouTube did not answer properly",
    ),
    _rule(r"content too short|fragment", False, "the download was cut short"),
    # Permanent: retrying this video with this resolver will not help.
    _rule(r"larger than max-?filesize", True, "the audio is larger than the size limit"),
    _rule(r"private video|video is private", True, "private video"),
    _rule(r"members[- ]only|channel.s members|join this channel", True, "members-only video"),
    _rule(
        r"only available to (?:youtube |music )?premium|premium members|requires (?:youtube )?premium",
        True,
        "YouTube Premium-only video",
    ),
    _rule(
        r"confirm your age|age[- ]restricted|inappropriate for some users|age[- ]verification",
        True,
        _AGE_RESTRICTED,
    ),
    _rule(r"in your country|geo[- ]?restrict|from your location", True, "not available here"),
    _rule(r"copyright", True, "blocked on copyright grounds"),
    _rule(
        r"premieres? in|premiere will begin|live event will begin|upcoming|scheduled for",
        True,
        "premiere or scheduled stream; not available yet",
    ),
    _rule(r"live ?stream|is live\b|live event|currently live", True, "live stream"),
    _rule(r"\bdrm\b", True, "DRM-protected video"),
    _rule(r"requires payment|purchase|rental", True, "paid video"),
    _rule(
        r"video unavailable|video is unavailable|video isn.t available|video is not available"
        r"|has been removed|no longer available|been terminated|terms of service|violat",
        True,
        "video unavailable or removed",
    ),
    _rule(
        r"incomplete youtube id|invalid url|unsupported url|not a valid url",
        True,
        "not a valid YouTube video",
    ),
    _rule(
        r"requested format is not available|no video formats found|only images are available",
        True,
        _NO_FORMAT,
    ),
)

# Warnings that mean formats went missing (a failed challenge, a missing PO token, SABR-only
# responses): a later "Requested format is not available" is then transient, not permanent.
_FORMATS_MISSING_RE = re.compile(
    r"solving failed|some formats may be missing|formats? (?:have been|has been|were) skipped"
    r"|missing a url|po token|\bsabr\b|javascript runtime|challenge solver",
    re.IGNORECASE,
)


def classify_ytdlp_error(
    message: str, *, notes: Sequence[str] = (), cookies: bool = False
) -> AcquisitionError:
    """Map a yt-dlp failure onto ``NotAcquirable`` (permanent) or ``AcquisitionFailed``.

    ``message`` is the error text (all lines); ``notes`` are the warnings and errors yt-dlp
    logged during the same call. Unknown errors are transient, with the sanitized first line.
    """
    text = redact(message)
    first = _first_line(text) or "yt-dlp failed"
    rule = next((r for r in ERROR_RULES if r.pattern.search(text)), None)
    if rule is None or rule.reason == _NO_FORMAT:
        hint = next((n for n in notes if _FORMATS_MISSING_RE.search(n)), None)
        if hint is not None:
            return AcquisitionFailed(
                f"formats went missing ({_first_line(redact(hint), 160)}); {CHALLENGE_HINT}"
            )
    if rule is None:
        return AcquisitionFailed(first)
    reason = rule.reason
    if reason == _AGE_RESTRICTED and not cookies:
        reason += "; set cookies_file to download age-restricted videos"
    if rule.permanent:
        return NotAcquirable(f"{reason}: {first}")
    return AcquisitionFailed(f"{reason}: {first}", retry_after=rule.retry_after)


def describe_exception(exc: BaseException) -> str:
    """The message of ``exc`` on the first line, then what caused it: the error a yt-dlp
    DownloadError wraps, an HTTP status, the exception chain."""
    lines: list[str] = []
    seen: set[int] = set()
    todo: list[BaseException] = [exc]
    while todo and len(seen) < 8:
        current = todo.pop(0)
        if id(current) in seen:
            continue
        seen.add(id(current))
        text = str(current).strip()
        name = type(current).__name__
        if not lines:
            lines.append(text or name)
            if text:
                lines.append(f"({name})")
        else:
            lines.append(f"caused by {name}: {text}" if text else f"caused by {name}")
        status = getattr(current, "status", None)
        if isinstance(status, int) and not isinstance(status, bool):
            lines.append(f"HTTP Error {status}")
        wrapped = getattr(current, "exc_info", None)
        if (
            isinstance(wrapped, tuple)
            and len(wrapped) > 1
            and isinstance(wrapped[1], BaseException)
        ):
            todo.append(wrapped[1])
        for linked in (getattr(current, "cause", None), current.__cause__):
            if isinstance(linked, BaseException):
                todo.append(linked)
    return "\n".join(lines)


def classify_exception(
    exc: BaseException, *, notes: Sequence[str] = (), cookies: bool = False
) -> AcquisitionError:
    return classify_ytdlp_error(describe_exception(exc), notes=notes, cookies=cookies)


# --------------------------------------------------------------------------------------
# Blocking yt-dlp work (worker threads only)
# --------------------------------------------------------------------------------------


def create_ydl(params: dict[str, Any]) -> Any:
    """Build a ``yt_dlp.YoutubeDL``. yt-dlp is imported here, in the worker thread, so its
    slow import never blocks the event loop and a broken install fails this resolver only.
    Tests monkeypatch this."""
    from yt_dlp import YoutubeDL

    return YoutubeDL(params)  # type: ignore[arg-type]


def create_transcoder(ydl: Any, settings: YtDlpSettings) -> Any:
    """yt-dlp's FFmpegExtractAudio post-processor, converting to ``settings.transcode_to``."""
    from yt_dlp.postprocessor import FFmpegExtractAudioPP

    quality = settings.mp3_quality if settings.transcode_to == "mp3" else settings.m4a_quality
    return FFmpegExtractAudioPP(
        ydl, preferredcodec=settings.transcode_to, preferredquality=_pp_quality(quality)
    )


def create_stream_client(settings: YtDlpSettings) -> httpx.AsyncClient:
    """The HTTP client eager fills stream through. Tests monkeypatch this."""
    timeout = httpx.Timeout(settings.socket_timeout_s, connect=min(10.0, settings.socket_timeout_s))
    transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0") if settings.force_ipv4 else None
    return httpx.AsyncClient(timeout=timeout, follow_redirects=True, transport=transport)


class _Cancelled(Exception):
    """Raised from yt-dlp's hooks once the caller has given up (timeout, shutdown)."""


_NOTABLE_RE = re.compile(r"larger than max-?filesize|smaller than min-?filesize", re.IGNORECASE)
_TOO_LARGE_RE = re.compile(r"larger than max-?filesize", re.IGNORECASE)
_RUNTIME_RE = re.compile(r"Solving JS challenges using (\w+)")


class _YtDlpLogger:
    """yt-dlp's ``logger``: everything goes to debug logging (redacted), and warnings and
    errors are kept so a failure can be explained afterwards."""

    max_notes = 50

    def __init__(self, log: logging.Logger) -> None:
        self._log = log
        self.notes: list[str] = []
        self.js_runtime: str | None = None  # the runtime that solved YouTube's challenges

    def debug(self, msg: str) -> None:
        text = redact(str(msg))
        self._log.debug("yt-dlp: %s", text)
        if _NOTABLE_RE.search(text):
            self._keep(text)
        if (match := _RUNTIME_RE.search(text)) is not None:
            self.js_runtime = match.group(1)

    def info(self, msg: str) -> None:
        self.debug(msg)

    def warning(self, msg: str) -> None:
        text = redact(str(msg))
        self._log.debug("yt-dlp warning: %s", text)
        self._keep(text)

    def error(self, msg: str) -> None:
        text = redact(str(msg))
        self._log.debug("yt-dlp error: %s", text)
        self._keep(text)

    @property
    def too_large(self) -> bool:
        return any(_TOO_LARGE_RE.search(note) for note in self.notes)

    def _keep(self, text: str) -> None:
        if len(self.notes) < self.max_notes:
            self.notes.append(text)


@dataclass(frozen=True)
class _Pick:
    """The format yt-dlp selected, as far as the checks before downloading need it."""

    format_id: str | None
    ext: str | None
    acodec: str | None
    abr_kbps: float | None
    filesize: int | None
    filesize_approx: int | None
    has_video: bool
    has_drm: bool


def _pick(info: Mapping[str, Any]) -> _Pick:
    parts = [p for p in info.get("requested_formats") or () if isinstance(p, Mapping)] or [info]
    audio = next((p for p in parts if p.get("acodec") not in (None, "none")), parts[0])

    def total(key: str) -> int | None:
        values: list[int] = []
        for part in parts:
            value = part.get(key)
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                return None
            values.append(value)
        return sum(values)

    return _Pick(
        format_id=_str_or_none(info.get("format_id")),
        ext=_str_or_none(info.get("ext")),
        acodec=_str_or_none(audio.get("acodec")),
        abr_kbps=_positive(audio.get("abr")),
        filesize=total("filesize"),
        filesize_approx=total("filesize_approx"),
        has_video=any(_has_video(p) for p in parts),
        has_drm=any(p.get("has_drm") is True for p in parts),
    )


def _has_video(fmt: Mapping[str, Any]) -> bool:
    vcodec = fmt.get("vcodec")
    if vcodec is None:
        return bool(fmt.get("height") or fmt.get("width"))
    return vcodec != "none"


def _check_pick(info: Mapping[str, Any], pick: _Pick, cap: int) -> None:
    """Refuse, before downloading anything, what must never be downloaded."""
    live = info.get("live_status")
    if (info.get("_type") or "video") != "video":
        raise NotAcquirable("not a single video")
    if live == "is_upcoming":
        raise NotAcquirable("premiere or scheduled stream; not available yet")
    if info.get("is_live") or live in _LIVE_STATES:
        raise NotAcquirable("live stream")
    if pick.has_video:
        raise NotAcquirable(
            f"settings.format picked a video stream ({pick.format_id}); "
            "only audio-only formats are downloaded"
        )
    if pick.acodec == "none":
        raise NotAcquirable(f"format {pick.format_id} has no audio")
    if pick.has_drm:
        raise NotAcquirable("DRM-protected video")
    if pick.filesize is not None and pick.filesize > cap:
        raise NotAcquirable(f"the audio is {pick.filesize} bytes, above the {cap}-byte limit")
    if pick.filesize is None and (pick.filesize_approx or 0) > cap * APPROX_SIZE_SLACK:
        raise NotAcquirable(
            f"the audio is about {pick.filesize_approx} bytes, above the {cap}-byte limit"
        )


def _require_ffmpeg(transcoder: Any, pick: _Pick) -> Any:
    if not getattr(transcoder, "available", False):
        raise NotAcquirable(
            f"the best audio ({pick.ext}/{pick.acodec}) is not a format Engine plays and "
            "ffmpeg was not found to transcode it; install ffmpeg or set ffmpeg_location"
        )
    return transcoder


def _download_blocking(
    video_id: str,
    job_dir: Path,
    settings: YtDlpSettings,
    log: logging.Logger,
    cache_dir: Path | None,
    cancel: threading.Event,
) -> AcquiredFile:
    ylog = _YtDlpLogger(log)
    cookies = _read_cookies(settings.cookies_file, log)

    def hook(_status: Mapping[str, Any]) -> None:
        if cancel.is_set():
            raise _Cancelled("the caller gave up")

    params = build_ydl_params(
        settings, logger=ylog, out_dir=job_dir, cookies=cookies, cache_dir=cache_dir, hook=hook
    )
    ok = False
    try:
        with create_ydl(params) as ydl:
            acquired = _download_with(ydl, video_id, job_dir, settings, ylog, cancel)
        if cancel.is_set():
            raise _Cancelled("the caller gave up")
        ok = True
        log.debug(
            "yt-dlp: %s done (format %s%s)",
            video_id,
            acquired.format_id,
            f", challenge solved with {ylog.js_runtime}" if ylog.js_runtime else "",
        )
        return acquired
    except AcquisitionError:
        raise
    except _Cancelled:
        raise AcquisitionFailed("download cancelled") from None
    except Exception as exc:
        raise _mapped(exc, ylog, cookies is not None, log, video_id) from None
    finally:
        if not ok and cancel.is_set():
            # The caller gave up and cleaned up already; remove whatever this thread wrote
            # since then.
            shutil.rmtree(job_dir, ignore_errors=True)


def _download_with(
    ydl: Any,
    video_id: str,
    job_dir: Path,
    settings: YtDlpSettings,
    ylog: _YtDlpLogger,
    cancel: threading.Event,
) -> AcquiredFile:
    cap = size_cap(settings)
    info = _as_info(ydl.extract_info(WATCH_URL + video_id, download=False))
    if cancel.is_set():
        raise _Cancelled("the caller gave up")
    pick = _pick(info)
    _check_pick(info, pick, cap)
    transcoder = None
    if engine_audio_ext(pick.ext, pick.acodec) is None:
        transcoder = _require_ffmpeg(create_transcoder(ydl, settings), pick)
        ydl.add_post_processor(transcoder, when="post_process")
    done = _as_info(ydl.process_ie_result(info, download=True))
    if cancel.is_set():
        raise _Cancelled("the caller gave up")
    path = _final_file(done, job_dir)
    if path is None:
        if ylog.too_large:
            raise NotAcquirable(f"the audio is larger than the {cap}-byte limit")
        last = f" ({ylog.notes[-1]})" if ylog.notes else ""
        raise AcquisitionFailed(f"yt-dlp finished without a file{last}")
    ext = engine_audio_ext(path.suffix, None if transcoder is not None else pick.acodec)
    if ext is None and transcoder is None:
        # The file is not what the pick promised: transcode it after the fact.
        transcoder = _require_ffmpeg(create_transcoder(ydl, settings), pick)
        path = _transcode_after(ydl, transcoder, done, path, job_dir)
        ext = engine_audio_ext(path.suffix)
    if ext is None:
        raise NotAcquirable(
            f"yt-dlp produced a {path.suffix or 'nameless'} file Engine cannot play"
        )
    return _verified(path, ext, info, pick, transcoded=transcoder is not None, cap=cap)


def _transcode_after(
    ydl: Any, transcoder: Any, info: Mapping[str, Any], path: Path, job_dir: Path
) -> Path:
    pp_info = {**info, "filepath": os.fspath(path), "ext": path.suffix.lstrip(".").lower()}
    result = ydl.run_pp(transcoder, pp_info)
    produced = result.get("filepath") if isinstance(result, Mapping) else None
    if isinstance(produced, str) and produced:
        new = Path(produced)
        if new.is_file() and _inside(new, job_dir.resolve()):
            return new
    return path


def _verified(
    path: Path, ext: AudioExt, info: Mapping[str, Any], pick: _Pick, *, transcoded: bool, cap: int
) -> AcquiredFile:
    size = path.stat().st_size
    if size <= 0:
        raise AcquisitionFailed("yt-dlp produced an empty file")
    if size > cap:
        raise NotAcquirable(f"the audio is {size} bytes, above the {cap}-byte limit")
    parsed, duration, kbps = _probe_audio(path)
    if not parsed or duration is None:
        # The audio cache refuses such a file as permanently unplayable; a broken download
        # is worth another try instead.
        raise AcquisitionFailed(f"the downloaded {ext} file does not parse as audio")
    if transcoded:
        codec: str | None = "aac" if ext == "m4a" else ext
        abr = kbps
    else:
        codec, abr = pick.acodec, pick.abr_kbps or kbps
    return AcquiredFile(
        path=path,
        ext=ext,
        size=size,
        duration_s=duration or _positive(info.get("duration")),
        format_id=pick.format_id,
        codec=codec,
        abr_kbps=abr,
        transcoded=transcoded,
    )


def _extract_blocking(
    video_id: str, settings: YtDlpSettings, log: logging.Logger, cache_dir: Path | None
) -> dict[str, Any]:
    ylog = _YtDlpLogger(log)
    cookies = _read_cookies(settings.cookies_file, log)
    params = build_ydl_params(settings, logger=ylog, cookies=cookies, cache_dir=cache_dir)
    # Only the format list matters here: never fail on settings.format.
    params["format"] = "bestaudio/best"
    params["ignore_no_formats_error"] = True
    # Eager fills only use https streams of exact size; the HLS/DASH manifests cost up to a
    # second of the budget and never yield one.
    params["extractor_args"] = {"youtube": {"skip": ["hls", "dash"]}}
    try:
        with create_ydl(params) as ydl:
            return _as_info(ydl.extract_info(WATCH_URL + video_id, download=False))
    except AcquisitionError:
        raise
    except Exception as exc:
        raise _mapped(exc, ylog, cookies is not None, log, video_id) from None


def _mapped(
    exc: Exception, ylog: _YtDlpLogger, cookies: bool, log: logging.Logger, video_id: str
) -> AcquisitionError:
    error = classify_exception(exc, notes=ylog.notes, cookies=cookies)
    # The traceback stays at debug level and is redacted: yt-dlp messages can carry signed
    # stream URLs.
    log.debug(
        "yt-dlp failed for %s (%s): %s",
        video_id,
        type(error).__name__,
        redact("".join(traceback.format_exception(exc))),
    )
    return error


def _as_info(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise AcquisitionFailed(f"yt-dlp returned {type(value).__name__} instead of video info")
    return dict(value)


def _read_cookies(path: Path | None, log: logging.Logger) -> str | None:
    if path is None:
        return None
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        log.warning("cookies_file %s is not readable (%s); going without", path, type(exc).__name__)
        return None


def _final_file(info: Mapping[str, Any], job_dir: Path) -> Path | None:
    candidates: list[Any] = []
    for item in info.get("requested_downloads") or ():
        if isinstance(item, Mapping):
            candidates += [item.get("filepath"), item.get("_filename")]
    candidates += [info.get("filepath"), info.get("_filename")]
    root = job_dir.resolve()
    for value in candidates:
        if isinstance(value, str) and value:
            path = Path(value)
            if path.is_file() and _inside(path, root):
                return path
    # Fall back to what is on disk: the media file yt-dlp left in the job directory.
    files = [
        p for p in job_dir.iterdir() if p.is_file() and not p.name.lower().endswith(_TEMP_SUFFIXES)
    ]
    files.sort(key=lambda p: (engine_audio_ext(p.suffix) is None, -p.stat().st_size, p.name))
    return files[0] if files else None


def _inside(path: Path, root: Path) -> bool:
    try:
        return path.resolve().is_relative_to(root)
    except OSError:
        return False


def _probe_audio(path: Path) -> tuple[bool, float | None, float | None]:
    """(parses as audio, duration in s, bitrate in kbps) according to mutagen."""
    try:
        audio = mutagen.File(os.fspath(path))
    except Exception:
        return False, None, None
    stream = getattr(audio, "info", None)
    if audio is None or stream is None:
        return False, None, None
    bitrate = _positive(getattr(stream, "bitrate", None))
    return True, _positive(getattr(stream, "length", None)), bitrate / 1000 if bitrate else None


def _make_job_dir(parent: Path, video_id: str) -> Path:
    parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"ytdlp-{video_id}-", dir=parent))


def _pp_quality(value: str | None) -> str | None:
    """yt-dlp's preferredquality: a number (0-10 VBR, above 10 kbps); "320k" is accepted."""
    if value is None:
        return None
    text = value.strip().lower().removesuffix("k")
    try:
        float(text)
    except ValueError:
        return None
    return text


def _positive(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return float(value)


def _str_or_none(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _str_headers(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    return {str(k): str(v) for k, v in value.items() if isinstance(v, str | int | float)}


# --------------------------------------------------------------------------------------
# Async API
# --------------------------------------------------------------------------------------


async def download_youtube_audio(
    video_id: str,
    out_dir: Path,
    *,
    settings: YtDlpSettings,
    run_sync: SyncRunner,
    log: logging.Logger,
    cache_dir: Path | None = None,
) -> AcquiredFile:
    """Download one video's audio into ``out_dir`` as a file Engine plays.

    Validates ``video_id`` (11 chars of [A-Za-z0-9_-]) before anything touches the network.
    Raises ``NotAcquirable`` for permanent problems and ``AcquisitionFailed`` for transient
    ones; never leaves partial files behind in ``out_dir`` on failure. The file lands in a
    fresh subdirectory of ``out_dir``, which the caller removes once it has used the file.
    ``cache_dir`` is yt-dlp's own cache (player signatures); None disables it.
    """
    if not is_video_id(video_id):
        raise NotAcquirable(f"not a YouTube video id: {sanitize(repr(video_id), max_len=40)}")
    try:
        job_dir = await asyncio.to_thread(_make_job_dir, out_dir, video_id)
    except OSError as exc:
        raise AcquisitionFailed(f"cannot create a download directory: {exc}") from None
    cancel = threading.Event()
    ok = False
    try:
        acquired = await run_sync(
            _download_blocking,
            video_id,
            job_dir,
            settings,
            log,
            cache_dir,
            cancel,
            timeout=settings.timeout_s,
        )
        ok = True
        return acquired
    except TimeoutError:
        raise AcquisitionFailed(
            f"timeout: yt-dlp did not finish within {settings.timeout_s:g} s"
        ) from None
    finally:
        if not ok:
            # A timed-out worker thread keeps running until its next progress hook; the flag
            # makes it stop and clean up after itself.
            cancel.set()
            await _remove_tree(job_dir)


async def extract_youtube_info(
    video_id: str,
    *,
    settings: YtDlpSettings,
    run_sync: SyncRunner,
    log: logging.Logger,
    timeout: float | None = None,
    cache_dir: Path | None = None,
) -> dict[str, Any]:
    """One video's info (formats, duration, license, ...) without downloading anything.

    The format list leaves out HLS and DASH manifest formats (not worth their time here:
    eager fills only use plain https streams of exact size)."""
    if not is_video_id(video_id):
        raise NotAcquirable(f"not a YouTube video id: {sanitize(repr(video_id), max_len=40)}")
    limit = settings.timeout_s if timeout is None else timeout
    try:
        info: dict[str, Any] = await run_sync(
            _extract_blocking, video_id, settings, log, cache_dir, timeout=limit
        )
    except TimeoutError:
        raise AcquisitionFailed(f"timeout: yt-dlp extraction took over {limit:g} s") from None
    return info


async def stream_into_fill(
    client: httpx.AsyncClient,
    fill: FillHandle,
    *,
    url: str,
    headers: Mapping[str, str],
    size: int,
) -> None:
    """Copy exactly ``size`` bytes from ``url`` into ``fill``, in sequential Range requests
    of at most ``EAGER_RANGE_BYTES`` bytes. Raises ``AcquisitionFailed`` when the server does
    not deliver exactly the promised bytes. The caller finishes or aborts the fill."""
    pos = fill.written
    while pos < size:
        end = min(pos + EAGER_RANGE_BYTES, size) - 1
        pos = await _fetch_range(client, fill, url, headers, pos, end, size)


_CONTENT_RANGE_RE = re.compile(r"^\s*bytes\s+(\d+)-(\d+)/(\d+|\*)\s*$", re.IGNORECASE)


class _RangeError(Exception):
    def __init__(self, message: str, *, retry: bool) -> None:
        super().__init__(message)
        self.retry = retry


async def _fetch_range(
    client: httpx.AsyncClient,
    fill: FillHandle,
    url: str,
    headers: Mapping[str, str],
    start: int,
    end: int,
    size: int,
) -> int:
    """Write bytes ``start..end`` (inclusive) into ``fill``; returns the next position."""
    pos = start
    problem = "no attempt made"
    for attempt in range(EAGER_RANGE_ATTEMPTS):
        if attempt:
            await asyncio.sleep(0.5 * 2 ** (attempt - 1))
        request_headers = {
            **headers,
            "Range": f"bytes={pos}-{end}",
            "Accept-Encoding": "identity",
        }
        try:
            async with client.stream("GET", url, headers=request_headers) as resp:
                last = _range_limit(resp, pos, end, size)
                # Identity encoding is enforced above, so these are the raw bytes.
                async for data in resp.aiter_bytes():
                    if pos + len(data) > last + 1:
                        raise AcquisitionFailed(f"the server sent more than bytes {start}-{last}")
                    if data:
                        await fill.write(data)
                        pos += len(data)
            if pos > last:
                return pos
            problem = f"connection closed at byte {pos} of {size}"
        except _RangeError as exc:
            if not exc.retry:
                raise AcquisitionFailed(str(exc)) from None
            problem = str(exc)
        except httpx.TransportError as exc:
            problem = f"{type(exc).__name__}: {exc}"
    raise AcquisitionFailed(f"bytes {start}-{end}: {redact(problem)}")


def _range_limit(resp: httpx.Response, start: int, end: int, size: int) -> int:
    """The last byte index ``resp`` may deliver; raises _RangeError when it is unusable."""
    status = resp.status_code
    encoding = resp.headers.get("content-encoding", "identity").strip().lower()
    if encoding not in ("", "identity"):
        raise _RangeError(f"compressed response ({encoding})", retry=False)
    if status == 206:
        match = _CONTENT_RANGE_RE.match(resp.headers.get("content-range", ""))
        if match is None:
            raise _RangeError("206 without a usable Content-Range", retry=False)
        first, last, total = int(match[1]), int(match[2]), match[3]
        if total != "*" and int(total) != size:
            raise _RangeError(f"the stream is {total} bytes, not the {size} promised", retry=False)
        if first != start or last < first or last > end:
            raise _RangeError(f"asked for bytes {start}-{end}, got {first}-{last}", retry=False)
        return last
    if status == 200:
        length = resp.headers.get("content-length", "")
        if start != 0:
            raise _RangeError("the server ignored the Range header", retry=False)
        if length.isdigit() and int(length) != size:
            raise _RangeError(f"the stream is {length} bytes, not the {size} promised", retry=False)
        return size - 1  # Range ignored: the whole stream follows
    if status in (408, 429) or status >= 500:
        raise _RangeError(f"HTTP {status}", retry=True)
    raise _RangeError(f"HTTP {status} (the stream URL expired or was refused)", retry=False)


async def _remove_tree(path: Path) -> None:
    # Even if this await is cancelled, the thread finishes the removal.
    await asyncio.to_thread(shutil.rmtree, path, ignore_errors=True)


async def _abort_fill(fill: FillHandle, reason: str) -> None:
    with contextlib.suppress(Exception):
        await fill.abort(reason)


# --------------------------------------------------------------------------------------
# The resolver
# --------------------------------------------------------------------------------------


class YtDlpResolver(BaseResolver):
    """Acquires YouTube tracks (``youtube:<video id>``) into the shared audio cache.

    ``resolve()`` never has anything: the ``cache`` resolver serves what ``prepare()``
    stored. ``prepare()`` runs once per track at a time; concurrent calls share one download.
    """

    id = "ytdlp"
    config_model = YtDlpSettings

    def __init__(self) -> None:
        super().__init__()
        self._settings = YtDlpSettings()
        self._ytdlp_cache: Path | None = None
        self._prepares: dict[str, asyncio.Task[None]] = {}
        self._eager: dict[str, asyncio.Task[bool]] = {}
        self._fills: dict[str, asyncio.Task[None]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._client: httpx.AsyncClient | None = None

    @property
    def settings(self) -> YtDlpSettings:
        return self._settings

    def handles(self, track: Track) -> bool:
        return track.provider == YOUTUBE_PROVIDER and is_video_id(track.key)

    def stream_hint(self, track: Track) -> StreamHint | None:
        return StreamHint("aac", self._settings.stream_max_kbps)

    async def start(self, ctx: ResolverContext) -> None:
        await super().start(ctx)
        self._settings = coerce_settings(ctx.settings)
        self._ytdlp_cache = ctx.data_dir / "yt-dlp-cache"
        runtimes = await asyncio.to_thread(find_js_runtimes, self._settings.js_runtimes)
        if runtimes:
            ctx.log.info("yt-dlp challenge solver runtime: %s", ", ".join(runtimes))
        else:
            ctx.log.warning(
                "no JavaScript runtime found (looked for %s); YouTube downloads will likely "
                "fail: install deno or node",
                ", ".join(self._settings.js_runtimes) or "none",
            )
        if ctx.audio_cache is None:
            ctx.log.warning("no audio cache available; ytdlp cannot store downloads")

    async def stop(self) -> None:
        tasks = [t for t in self._tasks if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=STOP_TIMEOUT_S)
        client, self._client = self._client, None
        if client is not None:
            with contextlib.suppress(Exception):
                await client.aclose()

    async def resolve(self, track: Track) -> AudioSource | None:
        return None  # the cache resolver serves what prepare() stored

    # -- background acquisition ----------------------------------------------------------

    async def prepare(self, track: Track) -> None:
        if not self.handles(track):
            raise NotAcquirable(f"{sanitize(track.ref, max_len=80)} is not a YouTube video")
        cache = self.ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        ref = track.ref
        task = self._prepares.get(ref)
        if task is None:
            task = self._spawn(self._prepare_once(track, cache), f"ytdlp-prepare-{track.key}")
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

    async def _prepare_once(self, track: Track, cache: AudioCacheAPI) -> None:
        ref = track.ref
        # An eager fill of this track may be under way: let it end first. Look up the fill
        # only after the eager start, which is what registers it.
        for registry in (self._eager, self._fills):
            pending: asyncio.Task[Any] | None = registry.get(ref)
            if pending is not None and not pending.done():
                await asyncio.wait({pending})
        if await cache.lookup(ref) is not None:
            return
        try:
            # A fresh directory per call (it may touch the disk), which the caller removes.
            work = await asyncio.to_thread(cache.work_dir)
        except OSError as exc:
            raise AcquisitionFailed(f"cannot create a work directory: {exc}") from None
        try:
            acquired = await download_youtube_audio(
                track.key,
                work,
                settings=self._settings,
                run_sync=self.ctx.run_sync,
                log=self.ctx.log,
                cache_dir=self._ytdlp_cache,
            )
            await cache.store(
                ref,
                acquired.path,
                ext=acquired.ext,
                source=f"ytdlp:{track.key}:{acquired.format_id or 'unknown'}",
                via=self.id,
                meta=track,
            )
        finally:
            await _remove_tree(work)
        self.ctx.log.info(
            "ytdlp: cached %s (format %s, %s%s, %.1f MB)",
            ref,
            acquired.format_id,
            acquired.ext,
            ", transcoded" if acquired.transcoded else "",
            acquired.size / 1e6,
        )

    # -- eager mode ------------------------------------------------------------------------

    async def eager(self, track: Track, budget_s: float) -> AudioSource | None:
        """GetTrack-time acquisition, when ``settings.eager`` is on.

        Within ``budget_s`` (capped by ``settings.eager_budget_s``): extract the formats
        without downloading, pick an AAC/M4A stream whose exact size YouTube states, begin a
        progressive fill of exactly that size, stream it in the background and return the
        cache's progressive source for it. None when disabled, over budget or when no exact
        size is known; the normal ``prepare()`` path still runs later. Never raises.

        Off by default: Engine accepting YouTube's DASH M4A as delivered is not verified on
        the Live 4 yet (the normal path remuxes it with ffmpeg first).
        """
        settings = self._settings
        cache = self._ctx.audio_cache if self._ctx is not None else None
        if not settings.eager or cache is None or not self.handles(track):
            return None
        budget = min(budget_s, settings.eager_budget_s)
        if not budget > 0:  # also NaN
            return None
        ref = track.ref
        deadline = asyncio.get_running_loop().time() + budget
        try:
            async with asyncio.timeout_at(deadline):
                existing = await cache.lookup(ref)
                if existing is not None:
                    return existing
                if ref in self._prepares:
                    return None  # a full download is already running
                task = self._eager.get(ref)
                if task is None:
                    task = self._spawn(
                        self._eager_start(track, cache, deadline), f"ytdlp-eager-{track.key}"
                    )
                    self._eager[ref] = task
                    task.add_done_callback(functools.partial(_forget, self._eager, ref))
                if not await asyncio.shield(task):
                    return None
                return await cache.lookup(ref)
        except TimeoutError:
            self.ctx.log.info("ytdlp: no eager fill for %s within %.1f s", ref, budget)
        except AcquisitionError as exc:
            self.ctx.log.info("ytdlp: no eager fill for %s: %s", ref, exc)
        except Exception:
            self.ctx.log.warning("ytdlp: eager start of %s failed", ref, exc_info=True)
        return None

    async def _eager_start(self, track: Track, cache: AudioCacheAPI, deadline: float) -> bool:
        """Runs as its own task, so the caller's deadline never interrupts begin_fill()
        between creating the fill and starting the task that feeds it."""
        ref = track.ref
        timeout = deadline - asyncio.get_running_loop().time() - EAGER_RESERVE_S
        if timeout <= 0:
            return False
        info = await extract_youtube_info(
            track.key,
            settings=self._settings,
            run_sync=self.ctx.run_sync,
            log=self.ctx.log,
            timeout=timeout,
            cache_dir=self._ytdlp_cache,
        )
        fmt = pick_eager_format(info, max_size=size_cap(self._settings))
        if fmt is None:
            self.ctx.log.info("ytdlp: %s has no AAC stream of known exact size", ref)
            return False
        if await cache.lookup(ref) is not None:
            return True
        fill = await cache.begin_fill(
            ref,
            size=fmt.size,
            ext="m4a",
            source=f"ytdlp:{track.key}:{fmt.format_id}",
            via=self.id,
            meta=track,
        )
        task = self._spawn(self._run_fill(fill, fmt, ref), f"ytdlp-fill-{track.key}")
        self._fills[ref] = task
        task.add_done_callback(functools.partial(_forget, self._fills, ref))
        self.ctx.log.info(
            "ytdlp: eager fill of %s started (format %s, %d bytes)", ref, fmt.format_id, fmt.size
        )
        return True

    async def _run_fill(self, fill: FillHandle, fmt: EagerFormat, ref: str) -> None:
        try:
            async with asyncio.timeout(self._settings.timeout_s):
                await stream_into_fill(
                    await self._stream_client(),
                    fill,
                    url=fmt.url,
                    headers=fmt.http_headers,
                    size=fmt.size,
                )
                await fill.finish()
        except asyncio.CancelledError:
            await _abort_fill(fill, "cancelled")
            raise
        except TimeoutError:
            self.ctx.log.warning("ytdlp: eager fill of %s timed out", ref)
            await _abort_fill(fill, "timeout")
        except Exception as exc:
            reason = sanitize(redact(str(exc)), max_len=300) or type(exc).__name__
            self.ctx.log.warning("ytdlp: eager fill of %s failed: %s", ref, reason)
            await _abort_fill(fill, reason)
        else:
            self.ctx.log.info("ytdlp: eager fill of %s complete (%d bytes)", ref, fmt.size)

    async def _stream_client(self) -> httpx.AsyncClient:
        if self._client is None:
            # Building the TLS context reads the CA bundle: tens of ms the loop must not wait.
            client = await asyncio.to_thread(create_stream_client, self._settings)
            if self._client is None:
                self._client = client
            else:  # another fill created one meanwhile
                await client.aclose()
        return self._client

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
            self.ctx.log.debug("ytdlp: task %s ended with %r", task.get_name(), exc)


def _forget(registry: dict[str, asyncio.Task[Any]], ref: str, task: asyncio.Task[Any]) -> None:
    if registry.get(ref) is task:
        del registry[ref]
