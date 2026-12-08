"""Tests for the yt-dlp resolver (``hub/resolve/ytdlp.py``).

What is real and what is faked:

- ``ScriptedYDL`` replaces ``create_ydl``: no yt-dlp, no network. It records the options it
  was built with, returns a canned info dict (a scrubbed real one, recorded with yt-dlp
  2026.10.21: ``tests/fixtures/ytdlp/info_SkVqJ1SGeL0.json``) and "downloads" by copying a
  committed audio fixture to the path the options name. ``FakeTranscoder`` stands in for
  ffmpeg in those tests.
- ``OfflineYDL`` is the real ``yt_dlp.YoutubeDL`` with only the network cut out: extraction
  returns the canned info and the HTTP downloader is a file copy. Option parsing, format
  selection, the output template, yt-dlp's post-processors and ffmpeg (FixupM4a, and
  FFmpegExtractAudio transcoding a real WebM/Opus file) all run for real. In its network
  mode yt-dlp's own HTTP downloader runs too, against fixture bytes served by ``urlopen``
  (cancellation through the progress hook, the max-filesize abort).
- Eager fills stream from an ``httpx.MockTransport`` serving fixture bytes by Range, into an
  in-test fake audio cache (``FakeAudioCache``) or into the real ``AudioCache`` on a real
  SQLite database (progressive reads while the fill runs, publish, failure).
- Live tests (``--live``) talk to YouTube; see the bottom of the file.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import hashlib
import inspect
import io
import json
import logging
import os
import re
import shutil
import tempfile
import threading
import time
import wave
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import httpx
import mutagen
import pytest

from hub.config import ResolveConfig
from hub.core.models import Track
from hub.resolve import ytdlp
from hub.resolve.base import (
    MAX_FILE_SIZE,
    MIME_TYPES,
    AcquisitionFailed,
    AudioExt,
    CachedAudio,
    FileAudioSource,
    NotAcquirable,
    ResolverContext,
    SourceChanged,
)
from hub.resolve.ytdlp import (
    CHALLENGE_HINT,
    WATCH_URL,
    YtDlpResolver,
    YtDlpSettings,
    build_ydl_params,
    classify_exception,
    classify_ytdlp_error,
    download_youtube_audio,
    engine_audio_ext,
    extract_youtube_info,
    find_js_runtimes,
    pick_eager_format,
    stream_into_fill,
)
from tests.fakes import FakeClock, make_resolver_context, thread_runner

FIXTURES = Path(__file__).parent / "fixtures"
YT_FIXTURES = FIXTURES / "ytdlp"
AUDIO = FIXTURES / "audio"

# The recorded info fixture and the live tests use the same video: "Caminandes 3: Llamigos"
# by the Blender Foundation (Blender channel, 2:30). YouTube lists it under "Creative Commons
# Attribution license (reuse allowed)" (CC BY 3.0, caminandes.com); the live eager test checks
# that license field.
VIDEO_ID = "SkVqJ1SGeL0"
REF = f"youtube:{VIDEO_ID}"
LOG = logging.getLogger("test.ytdlp")
HAS_FFMPEG = shutil.which("ffmpeg") is not None and shutil.which("ffprobe") is not None
needs_ffmpeg = pytest.mark.skipif(not HAS_FFMPEG, reason="ffmpeg/ffprobe not on PATH")


def load_info() -> dict[str, Any]:
    info: dict[str, Any] = json.loads((YT_FIXTURES / f"info_{VIDEO_ID}.json").read_text("utf-8"))
    return info


def picked(format_id: str, info: dict[str, Any] | None = None) -> dict[str, Any]:
    """The info dict as yt-dlp returns it once it selected ``format_id``."""
    info = copy.deepcopy(info or load_info())
    fmt = next(f for f in info["formats"] if f["format_id"] == format_id)
    info.update(copy.deepcopy(fmt))
    return info


def youtube_track(key: str = VIDEO_ID) -> Track:
    return Track(provider="youtube", key=key, title="Caminandes 3: Llamigos", artists=["Blender"])


# --------------------------------------------------------------------------------------
# Scripted stand-in for yt_dlp.YoutubeDL
# --------------------------------------------------------------------------------------


@dataclass
class Script:
    info: dict[str, Any] | None = None
    source: Path | None = None  # what the "download" produces; None: no file at all
    file_ext: str | None = None  # write the download under this extension instead
    extract_error: Exception | None = None
    download_error: Exception | None = None
    download_messages: list[str] = field(default_factory=list)
    extract_delay: float = 0.0
    block: threading.Event | None = None  # hold the download, reporting progress, until set
    hook_raised: list[BaseException] = field(default_factory=list)
    exited: threading.Event = field(default_factory=threading.Event)
    instances: list[ScriptedYDL] = field(default_factory=list)
    calls: list[tuple[Any, ...]] = field(default_factory=list)


class ScriptedYDL:
    def __init__(self, script: Script, params: dict[str, Any]) -> None:
        self.script = script
        self.params = params
        self.post_processors: list[tuple[Any, str]] = []
        self.closed = False
        script.instances.append(self)

    def __enter__(self) -> ScriptedYDL:
        return self

    def __exit__(self, *exc: object) -> None:
        self.closed = True

    def extract_info(self, url: str, download: bool = True) -> dict[str, Any]:
        self.script.calls.append(("extract_info", url, download))
        self.params["logger"].debug("[youtube] [jsc:node] Solving JS challenges using node")
        if self.script.extract_delay:
            time.sleep(self.script.extract_delay)
        if self.script.extract_error is not None:
            raise self.script.extract_error
        assert self.script.info is not None
        return copy.deepcopy(self.script.info)

    def add_post_processor(self, pp: Any, when: str = "post_process") -> None:
        self.post_processors.append((pp, when))

    def process_ie_result(self, info: dict[str, Any], download: bool = True) -> dict[str, Any]:
        self.script.calls.append(("process_ie_result", info.get("format_id"), download))
        try:
            return self._download(info)
        finally:
            self.script.exited.set()

    def _download(self, info: dict[str, Any]) -> dict[str, Any]:
        target = self._target(info)
        if self.script.block is not None:
            Path(target + ".part").write_bytes(b"partial")
            while not self.script.block.wait(0.01):
                for hook in self.params.get("progress_hooks", []):
                    try:
                        hook({"status": "downloading"})
                    except BaseException as exc:
                        self.script.hook_raised.append(exc)
                        raise
            os.remove(target + ".part")
        if self.script.download_error is not None:
            Path(target + ".part").write_bytes(b"partial")
            raise self.script.download_error
        for message in self.script.download_messages:
            self.params["logger"].debug(message)
        if self.script.source is None:
            return info
        shutil.copyfile(self.script.source, target)
        path = target
        for pp, _when in self.post_processors:
            path = pp.convert(path)
        out = dict(info)
        out["requested_downloads"] = [{**info, "filepath": path, "_filename": target}]
        return out

    def run_pp(self, pp: Any, info: dict[str, Any]) -> dict[str, Any]:
        return {**info, "filepath": pp.convert(info["filepath"])}

    def _target(self, info: dict[str, Any]) -> str:
        template: str = self.params["outtmpl"]["default"]
        ext = self.script.file_ext or info["ext"]
        return template.replace("%(id)s", info["id"]).replace("%(ext)s", ext).replace("%%", "%")


class FakeTranscoder:
    """Stands in for FFmpegExtractAudioPP: "converts" by copying a fixture of the target."""

    def __init__(self, target: Path, *, available: bool = True) -> None:
        self.target = target
        self.available = available
        self.converted: list[str] = []

    def convert(self, path: str) -> str:
        new = str(Path(path).with_suffix(self.target.suffix))
        shutil.copyfile(self.target, new)
        os.remove(path)
        self.converted.append(path)
        return new


@pytest.fixture
def scripted(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Script]:
    def install(**kwargs: Any) -> Script:
        script = Script(**kwargs)
        monkeypatch.setattr(ytdlp, "create_ydl", lambda params: ScriptedYDL(script, params))
        return script

    return install


@pytest.fixture
def no_transcoder(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(ydl: Any, settings: YtDlpSettings) -> Any:
        raise AssertionError("no transcoder should be needed")

    monkeypatch.setattr(ytdlp, "create_transcoder", refuse)


@pytest.fixture
def fake_transcoder(monkeypatch: pytest.MonkeyPatch) -> Callable[..., FakeTranscoder]:
    def install(target: Path = AUDIO / "tone.mp3", *, available: bool = True) -> FakeTranscoder:
        transcoder = FakeTranscoder(target, available=available)
        monkeypatch.setattr(ytdlp, "create_transcoder", lambda ydl, settings: transcoder)
        return transcoder

    return install


def files_under(path: Path) -> list[Path]:
    return [p for p in path.rglob("*") if p.is_file()] if path.exists() else []


async def wait_until(check: Callable[[], Any], timeout: float = 10.0) -> Any:
    """Poll ``check`` (plain or async) until it returns something truthy; return that."""
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if inspect.isawaitable(value):
            value = await value
        if value:
            return value
        if time.monotonic() >= deadline:
            raise TimeoutError(f"condition not met within {timeout:g} s")
        await asyncio.sleep(0.01)


SETTINGS = YtDlpSettings(js_runtimes=["node"])


async def download(out_dir: Path, settings: YtDlpSettings = SETTINGS, **kwargs: Any) -> Any:
    return await download_youtube_audio(
        VIDEO_ID, out_dir, settings=settings, run_sync=thread_runner, log=LOG, **kwargs
    )


# --------------------------------------------------------------------------------------
# Option building
# --------------------------------------------------------------------------------------


def test_build_params_defaults(tmp_path: Path) -> None:
    settings = YtDlpSettings()
    logger = object()
    job = tmp_path / "job"
    params = build_ydl_params(
        settings, logger=logger, out_dir=job, js_runtimes={"node": {"path": "/opt/node"}}
    )
    assert params["format"] == settings.format
    assert params["outtmpl"] == {"default": os.path.join(str(job), "%(id)s.%(ext)s")}
    assert params["noplaylist"] is True
    assert params["quiet"] is True
    assert params["no_warnings"] is True
    assert params["logger"] is logger
    assert params["socket_timeout"] == settings.socket_timeout_s
    assert params["retries"] == 3
    assert params["fragment_retries"] == 3
    assert params["max_filesize"] == MAX_FILE_SIZE
    assert params["js_runtimes"] == {"node": {"path": "/opt/node"}}
    assert params["remote_components"] == []
    assert params["cachedir"] is False
    for absent in ("source_address", "cookiefile", "ffmpeg_location", "skip_download"):
        assert absent not in params
    # Never a video stream and never a transcode by default: no post-processors up front.
    assert "postprocessors" not in params
    assert "bestaudio" in settings.format and "best/" not in settings.format


def test_build_params_options(tmp_path: Path) -> None:
    settings = YtDlpSettings(
        force_ipv4=True,
        ffmpeg_location="C:/tools/ffmpeg/bin",
        max_filesize=10**12,
        socket_timeout_s=7.5,
        retries=1,
        fragment_retries=2,
        remote_components=["ejs:github"],
    )

    def hook(status: Any) -> None:
        return None

    job = tmp_path / "100%"
    cookies = "# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tSID\tsecret\n"
    params = build_ydl_params(
        settings,
        logger=None,
        out_dir=job,
        js_runtimes={},
        cookies=cookies,
        cache_dir=tmp_path / "cache",
        hook=hook,
    )
    assert params["source_address"] == "0.0.0.0"
    assert params["ffmpeg_location"] == "C:/tools/ffmpeg/bin"
    assert params["max_filesize"] == MAX_FILE_SIZE  # the hard cap wins
    assert params["socket_timeout"] == 7.5
    assert params["retries"] == 1
    assert params["fragment_retries"] == 2
    assert params["remote_components"] == ["ejs:github"]
    # A stream, so yt-dlp never writes the jar back into the user's file.
    assert params["cookiefile"].getvalue() == cookies
    assert params["cachedir"] == str(tmp_path / "cache")
    assert params["progress_hooks"] == [hook]
    assert params["postprocessor_hooks"] == [hook]
    assert params["outtmpl"]["default"].startswith(str(tmp_path / "100%%"))
    assert params["js_runtimes"] == {}


def test_build_params_extraction_only() -> None:
    params = build_ydl_params(YtDlpSettings(), logger=None, js_runtimes={})
    assert params["skip_download"] is True
    assert "outtmpl" not in params


def test_find_js_runtimes_keeps_only_available_ones() -> None:
    where = {
        "node": "/opt/node/bin/node",
        "qjs": "/usr/bin/qjs",
        "/custom/deno": "/custom/deno",
    }
    assert find_js_runtimes(["deno", "node"], which=where.get) == {
        "node": {"path": "/opt/node/bin/node"}
    }
    assert find_js_runtimes(["quickjs", "rhino", "node", "node"], which=where.get) == {
        "quickjs": {"path": "/usr/bin/qjs"},
        "node": {"path": "/opt/node/bin/node"},
    }
    assert find_js_runtimes(["deno:/custom/deno"], which=where.get) == {
        "deno": {"path": "/custom/deno"}
    }
    assert find_js_runtimes(["deno", "bun"], which=where.get) == {}


def test_real_youtubedl_accepts_the_options(tmp_path: Path) -> None:
    """The option names and shapes are the ones this yt-dlp version expects."""
    yt_dlp = pytest.importorskip("yt_dlp")
    notes: list[str] = []
    logger = SimpleNamespace(
        debug=lambda m: None, info=lambda m: None, warning=notes.append, error=notes.append
    )
    params = build_ydl_params(
        YtDlpSettings(force_ipv4=True),
        logger=logger,
        out_dir=tmp_path,
        js_runtimes={"node": {"path": "/opt/node/bin/node"}},
        cookies="# Netscape HTTP Cookie File\n",
        cache_dir=tmp_path / "cache",
    )
    with yt_dlp.YoutubeDL(params) as ydl:
        assert ydl.params["js_runtimes"] == {"node": {"path": "/opt/node/bin/node"}}
        assert ydl.params["remote_components"] == set()
        assert callable(ydl.format_selector)
        assert ydl.params["outtmpl"]["default"].endswith("%(id)s.%(ext)s")
    assert notes == []  # no "unsupported runtime" or other complaints


@pytest.mark.parametrize(
    ("ext", "acodec", "expected"),
    [
        ("m4a", "mp4a.40.2", "m4a"),
        ("m4a", None, "m4a"),
        (".M4A", "aac", "m4a"),
        ("mp4", "mp4a.40.5", "m4a"),
        ("m4a", "ec-3", None),
        ("m4a", "ac-3", None),
        ("m4a", "opus", None),
        ("webm", "opus", None),
        ("opus", "opus", None),
        ("aac", "aac", None),  # raw ADTS needs an MP4 container first
        ("mp3", "mp3", "mp3"),
        ("ogg", "vorbis", "ogg"),
        ("ogg", "opus", None),
        ("flac", "flac", "flac"),
        ("wav", None, "wav"),
        ("aiff", None, "aiff"),
        ("m4a", "none", None),
        (None, "mp4a.40.2", None),
        ("", None, None),
    ],
)
def test_engine_audio_ext(ext: str | None, acodec: str | None, expected: str | None) -> None:
    assert engine_audio_ext(ext, acodec) == expected


# --------------------------------------------------------------------------------------
# Error mapping
# --------------------------------------------------------------------------------------

ERROR_CASES: list[tuple[str, type[Exception], str]] = [
    # permanent
    (
        "ERROR: [youtube] abc: Video unavailable. This video has been removed by the uploader",
        NotAcquirable,
        "unavailable",
    ),
    (
        "ERROR: [youtube] abc: Video unavailable. This video is no longer available because the "
        "YouTube account associated with this video has been terminated.",
        NotAcquirable,
        "unavailable",
    ),
    (
        "ERROR: [youtube] abc: Private video. Sign in if you've been granted access to this "
        "video. Use --cookies-from-browser or --cookies for the authentication. See  "
        "https://github.com/yt-dlp/yt-dlp/wiki/FAQ#how-do-i-pass-cookies-to-yt-dlp  for how to "
        "manually pass cookies.",
        NotAcquirable,
        "private video",
    ),
    (
        "ERROR: [youtube] abc: Join this channel to get access to members-only content like this "
        "video, and other exclusive perks.",
        NotAcquirable,
        "members-only",
    ),
    (
        "ERROR: [youtube] abc: This video is only available to Music Premium members",
        NotAcquirable,
        "premium",
    ),
    (
        "ERROR: [youtube] abc: This video requires YouTube Premium",
        NotAcquirable,
        "premium",
    ),
    (
        "ERROR: [youtube] abc: Sign in to confirm your age. This video may be inappropriate for "
        "some users. Use --cookies-from-browser or --cookies for the authentication.",
        NotAcquirable,
        "age-restricted",
    ),
    (
        "ERROR: [youtube] abc: The uploader has not made this video available in your country",
        NotAcquirable,
        "not available here",
    ),
    (
        "ERROR: [youtube] abc: Video unavailable. This video contains content from SME, who has "
        "blocked it on copyright grounds",
        NotAcquirable,
        "copyright",
    ),
    ("ERROR: [youtube] abc: Premieres in 2 hours", NotAcquirable, "premiere"),
    (
        "ERROR: [youtube] abc: This live event will begin in a few moments.",
        NotAcquirable,
        "premiere",
    ),
    (
        "ERROR: [youtube] abc: This live stream recording is not available.",
        NotAcquirable,
        "live stream",
    ),
    ("ERROR: [youtube] abc: This video is DRM protected", NotAcquirable, "DRM"),
    (
        "ERROR: [youtube] abc: Requested format is not available. Use --list-formats for a list "
        "of available formats",
        NotAcquirable,
        "no audio-only format",
    ),
    (
        "[download] File is larger than max-filesize (300000000 bytes > 250000000 bytes). "
        "Aborting.",
        NotAcquirable,
        "larger than the size limit",
    ),
    # transient
    (
        "ERROR: [youtube] abc: Unable to download API page: HTTP Error 429: Too Many Requests "
        "(caused by <HTTPError 429: Too Many Requests>)",
        AcquisitionFailed,
        "429",
    ),
    (
        "ERROR: [youtube] abc: Video unavailable. This content isn't available, try again later. "
        "The current session has been rate-limited by YouTube for up to an hour.",
        AcquisitionFailed,
        "rate-limited",
    ),
    (
        "ERROR: [youtube] abc: Sign in to confirm you\u2019re not a bot. Use "
        "--cookies-from-browser or --cookies for the authentication.",
        AcquisitionFailed,
        "bot check",
    ),
    (
        "ERROR: [youtube] abc: Unable to download webpage: <urlopen error [WinError 10054] An "
        "existing connection was forcibly closed by the remote host> (caused by "
        "TransportError('...'))",
        AcquisitionFailed,
        "network",
    ),
    (
        "ERROR: [youtube] abc: Unable to download webpage: The read operation timed out",
        AcquisitionFailed,
        "timeout",
    ),
    (
        "ERROR: unable to download video data: [Errno 104] Connection reset by peer",
        AcquisitionFailed,
        "network",
    ),
    (
        "ERROR: [youtube] abc: Unable to download webpage: HTTP Error 503: Service Unavailable",
        AcquisitionFailed,
        "did not answer",
    ),
    (
        "ERROR: unable to download video data: HTTP Error 403: Forbidden",
        AcquisitionFailed,
        "yt-dlp-ejs",
    ),
    (
        "WARNING: [youtube] abc: n challenge solving failed: Some formats may be missing. Ensure "
        "you have a supported JavaScript runtime and challenge solver script distribution "
        "installed.",
        AcquisitionFailed,
        "yt-dlp-ejs",
    ),
    (
        "ERROR: [youtube] abc: Signature solving failed: Some formats may be missing.",
        AcquisitionFailed,
        "challenge",
    ),
    (
        "ERROR: [youtube] abc: All player responses are invalid. Your IP is likely being blocked "
        "by Youtube",
        AcquisitionFailed,
        "blocking",
    ),
    (
        # An outdated or blocked client, not a property of the video.
        "ERROR: [youtube] abc: The following content is not available on this app.. Watch on "
        "the latest version of YouTube.",
        AcquisitionFailed,
        "not available on this app",
    ),
    ("ERROR: something entirely new\nwith a second line", AcquisitionFailed, "entirely new"),
]


@pytest.mark.parametrize(("message", "kind", "fragment"), ERROR_CASES)
def test_error_table(message: str, kind: type[Exception], fragment: str) -> None:
    error = classify_ytdlp_error(message)
    assert type(error) is kind
    assert fragment.lower() in str(error).lower()
    assert "\n" not in str(error)


def test_rate_limits_carry_retry_after() -> None:
    rate_limited = classify_ytdlp_error("ERROR: [youtube] x: HTTP Error 429: Too Many Requests")
    assert isinstance(rate_limited, AcquisitionFailed)
    assert rate_limited.retry_after == 900.0
    session = classify_ytdlp_error(
        "ERROR: [youtube] x: Video unavailable. This content isn't available, try again later."
    )
    assert isinstance(session, AcquisitionFailed)
    assert session.retry_after == 3600.0


def test_missing_formats_after_a_failed_challenge_are_transient() -> None:
    message = "ERROR: [youtube] abc: Requested format is not available."
    notes = [
        "[youtube] abc: n challenge solving failed: Some formats may be missing. Ensure you "
        "have a supported JavaScript runtime and challenge solver script distribution installed."
    ]
    error = classify_ytdlp_error(message, notes=notes)
    assert isinstance(error, AcquisitionFailed)
    assert CHALLENGE_HINT in str(error)
    assert isinstance(classify_ytdlp_error(message), NotAcquirable)
    sabr = ["Some web client https formats have been skipped as they are missing a url."]
    assert isinstance(classify_ytdlp_error("ERROR: weird", notes=sabr), AcquisitionFailed)


def test_age_restriction_hint_depends_on_cookies() -> None:
    message = "ERROR: [youtube] abc: Sign in to confirm your age."
    assert "cookies_file" in str(classify_ytdlp_error(message, cookies=False))
    assert "cookies_file" not in str(classify_ytdlp_error(message, cookies=True))


def test_unknown_errors_are_sanitized_and_redacted() -> None:
    error = classify_ytdlp_error(
        "ERROR: boom\x07 at https://rr1.googlevideo.com/videoplayback?sig=SECRET&pot=TOKEN\nmore"
    )
    assert isinstance(error, AcquisitionFailed)
    text = str(error)
    assert text.startswith("boom")
    assert "SECRET" not in text and "TOKEN" not in text and "\x07" not in text
    assert "googlevideo.com/videoplayback" in text


def test_classify_exception_reads_wrapped_yt_dlp_errors() -> None:
    utils = pytest.importorskip("yt_dlp.utils")
    inner = utils.ExtractorError(
        "Private video. Sign in if you've been granted access", expected=True, ie="youtube"
    )
    outer = utils.DownloadError("ERROR: [youtube] abc: oops", (type(inner), inner, None))
    assert isinstance(classify_exception(outer), NotAcquirable)
    geo = utils.GeoRestrictedError("This video is blocked", countries=["US"])
    assert isinstance(classify_exception(geo), NotAcquirable)

    class StatusError(Exception):
        status = 429

    assert isinstance(classify_exception(StatusError("boom")), AcquisitionFailed)
    assert classify_exception(StatusError("boom")).retry_after == 900.0  # type: ignore[attr-defined]
    assert "timeout" in str(classify_exception(TimeoutError()))
    assert "network" in str(classify_exception(ConnectionResetError(104, "reset")))


# --------------------------------------------------------------------------------------
# download_youtube_audio
# --------------------------------------------------------------------------------------


async def test_download_m4a_without_transcoding(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    out = tmp_path / "out"
    acquired = await download(out)
    assert acquired.ext == "m4a"
    assert acquired.transcoded is False
    assert acquired.format_id == "140"
    assert acquired.codec == "mp4a.40.2"
    assert acquired.abr_kbps == pytest.approx(129.52)
    assert acquired.size == (AUDIO / "tone.m4a").stat().st_size
    assert acquired.duration_s is not None and 1.5 < acquired.duration_s < 2.5
    assert acquired.path.read_bytes() == (AUDIO / "tone.m4a").read_bytes()
    # A fresh subdirectory of out_dir, named by the output template.
    assert acquired.path.parent.parent == out
    assert acquired.path.name == f"{VIDEO_ID}.m4a"
    (ydl,) = script.instances
    assert ydl.params["outtmpl"] == {
        "default": os.path.join(str(acquired.path.parent), "%(id)s.%(ext)s")
    }
    assert ydl.post_processors == []
    assert "extractor_args" not in ydl.params  # downloads keep every fallback format
    assert ydl.closed
    assert script.calls == [
        ("extract_info", WATCH_URL + VIDEO_ID, False),
        ("process_ie_result", "140", True),
    ]


async def test_download_passes_only_available_js_runtimes(
    tmp_path: Path,
    scripted: Callable[..., Script],
    no_transcoder: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        ytdlp.shutil, "which", lambda name: "/opt/node/bin/node" if name == "node" else None
    )
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    await download(tmp_path, YtDlpSettings(js_runtimes=["deno", "node"]))
    assert script.instances[0].params["js_runtimes"] == {"node": {"path": "/opt/node/bin/node"}}


async def test_download_transcodes_an_unplayable_pick(
    tmp_path: Path,
    scripted: Callable[..., Script],
    fake_transcoder: Callable[..., FakeTranscoder],
) -> None:
    transcoder = fake_transcoder(AUDIO / "tone.mp3")
    script = scripted(info=picked("251"), source=YT_FIXTURES / "tone.webm")
    acquired = await download(tmp_path, YtDlpSettings(js_runtimes=[], transcode_to="mp3"))
    assert acquired.ext == "mp3"
    assert acquired.transcoded is True
    assert acquired.codec == "mp3"
    assert acquired.format_id == "251"
    assert acquired.path.suffix == ".mp3"
    assert acquired.path.read_bytes() == (AUDIO / "tone.mp3").read_bytes()
    (ydl,) = script.instances
    assert ydl.post_processors == [(transcoder, "post_process")]
    assert [Path(p).suffix for p in transcoder.converted] == [".webm"]
    assert not any(p.suffix == ".webm" for p in files_under(tmp_path))


async def test_download_transcodes_after_the_fact_when_the_file_differs(
    tmp_path: Path,
    scripted: Callable[..., Script],
    fake_transcoder: Callable[..., FakeTranscoder],
) -> None:
    transcoder = fake_transcoder(AUDIO / "tone.m4a")
    # The pick said AAC/M4A, but a WebM arrived: it is converted after the download.
    scripted(info=picked("140"), source=YT_FIXTURES / "tone.webm", file_ext="webm")
    acquired = await download(tmp_path)
    assert acquired.ext == "m4a"
    assert acquired.transcoded is True
    assert len(transcoder.converted) == 1


async def test_download_without_ffmpeg_is_not_acquirable(
    tmp_path: Path,
    scripted: Callable[..., Script],
    fake_transcoder: Callable[..., FakeTranscoder],
) -> None:
    fake_transcoder(available=False)
    script = scripted(info=picked("251"), source=YT_FIXTURES / "tone.webm")
    with pytest.raises(NotAcquirable, match="ffmpeg"):
        await download(tmp_path)
    assert [c[0] for c in script.calls] == ["extract_info"]  # never downloaded
    assert files_under(tmp_path) == []


@pytest.mark.parametrize(
    ("change", "match"),
    [
        ({"__format": "18"}, "video stream"),
        ({"live_status": "is_live", "is_live": True}, "live stream"),
        ({"live_status": "is_upcoming"}, "premiere"),
        ({"has_drm": True}, "DRM"),
        ({"filesize": MAX_FILE_SIZE + 1}, "above the"),
        ({"filesize": None, "filesize_approx": MAX_FILE_SIZE * 2}, "about"),
        ({"_type": "playlist"}, "not a single video"),
    ],
)
async def test_download_refuses_before_downloading(
    tmp_path: Path,
    scripted: Callable[..., Script],
    no_transcoder: None,
    change: dict[str, Any],
    match: str,
) -> None:
    change = dict(change)
    info = picked(change.pop("__format", "140"))
    info.update(change)
    script = scripted(info=info, source=AUDIO / "tone.m4a")
    with pytest.raises(NotAcquirable, match=match):
        await download(tmp_path)
    assert [c[0] for c in script.calls] == ["extract_info"]
    assert files_under(tmp_path) == []


async def test_max_filesize_abort_is_not_acquirable(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    info = picked("140")
    info["filesize"] = None  # unknown up front; yt-dlp aborts on the Content-Length
    scripted(
        info=info,
        source=None,
        download_messages=[
            "[download] File is larger than max-filesize (300000000 bytes > 250000000 bytes). "
            "Aborting."
        ],
    )
    with pytest.raises(NotAcquirable, match="larger than"):
        await download(tmp_path)
    assert files_under(tmp_path) == []


async def test_size_cap_checked_on_the_finished_file(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    info = picked("140")
    info["filesize"] = None
    info["filesize_approx"] = 500
    scripted(info=info, source=AUDIO / "tone.m4a")
    with pytest.raises(NotAcquirable, match="above the 1000-byte limit"):
        await download(tmp_path, YtDlpSettings(js_runtimes=[], max_filesize=1000))
    assert files_under(tmp_path) == []


async def test_unparseable_download_is_transient_and_removed(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    junk = tmp_path / "junk.bin"
    junk.write_bytes(b"\x00" * 4096)
    out = tmp_path / "out"
    scripted(info=picked("140"), source=junk)
    with pytest.raises(AcquisitionFailed, match="does not parse"):
        await download(out)
    assert files_under(out) == []


async def test_extraction_errors_are_mapped(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    scripted(extract_error=Exception("ERROR: [youtube] abc: Private video. Sign in if you've"))
    with pytest.raises(NotAcquirable, match="private video"):
        await download(tmp_path)
    assert files_under(tmp_path) == []


async def test_download_errors_are_mapped_and_partial_files_removed(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    script = scripted(
        info=picked("140"),
        source=AUDIO / "tone.m4a",
        download_error=Exception("ERROR: unable to download video data: HTTP Error 429: Too Many"),
    )
    with pytest.raises(AcquisitionFailed, match="429") as raised:
        await download(tmp_path)
    assert raised.value.retry_after == 900.0
    assert script.calls[-1][0] == "process_ie_result"
    assert files_under(tmp_path) == []  # the .part file went with the job directory


async def test_run_sync_timeout_is_transient_and_cleans_up(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    block = threading.Event()
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a", block=block)
    try:
        started = time.monotonic()
        with pytest.raises(AcquisitionFailed, match=r"^timeout"):
            await download(tmp_path, YtDlpSettings(js_runtimes=[], timeout_s=0.5))
        assert time.monotonic() - started < 3.0
        assert files_under(tmp_path) == []
        # The abandoned worker thread is told to stop through the progress hook.
        assert await asyncio.to_thread(script.exited.wait, 5.0)
        assert script.hook_raised and type(script.hook_raised[0]).__name__ == "_Cancelled"
        assert files_under(tmp_path) == []
    finally:
        block.set()


@dataclass
class Worker:
    """What the abandoned worker thread of one download did, once it ended."""

    done: threading.Event = field(default_factory=threading.Event)
    errors: list[BaseException] = field(default_factory=list)


@pytest.fixture
def worker(monkeypatch: pytest.MonkeyPatch) -> Worker:
    seen = Worker()
    real = ytdlp._download_blocking

    def tracked(*args: Any, **kwargs: Any) -> Any:
        try:
            return real(*args, **kwargs)
        except BaseException as exc:
            seen.errors.append(exc)
            raise
        finally:
            seen.done.set()

    monkeypatch.setattr(ytdlp, "_download_blocking", tracked)
    return seen


async def test_timeout_during_extraction_never_starts_the_download(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None, worker: Worker
) -> None:
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a", extract_delay=0.6)
    with pytest.raises(AcquisitionFailed, match=r"^timeout"):
        await download(tmp_path, YtDlpSettings(js_runtimes=[], timeout_s=0.2))
    assert files_under(tmp_path) == []
    # The thread finishes the extraction, sees that the caller gave up and stops there.
    assert await asyncio.to_thread(worker.done.wait, 5.0)
    assert [c[0] for c in script.calls] == ["extract_info"]
    assert [str(e) for e in worker.errors] == ["download cancelled"]
    assert files_under(tmp_path) == []


async def test_download_accepts_info_with_a_null_type(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    info = picked("140")
    info["_type"] = None
    scripted(info=info, source=AUDIO / "tone.m4a")
    acquired = await download(tmp_path)
    assert acquired.ext == "m4a" and acquired.format_id == "140"


async def test_download_without_a_duration_is_transient(
    tmp_path: Path, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    silent = tmp_path / "silent.wav"
    with wave.open(str(silent), "wb") as w:
        w.setnchannels(2)
        w.setsampwidth(2)
        w.setframerate(44100)
        w.writeframes(b"")
    parsed = mutagen.File(silent)
    assert parsed is not None and parsed.info.length == 0  # parses, but has no audio
    out = tmp_path / "out"
    scripted(info=picked("140"), source=silent, file_ext="wav")
    with pytest.raises(AcquisitionFailed, match="does not parse"):
        await download(out)
    assert files_under(out) == []


@pytest.mark.parametrize(
    "video_id", ["", "short", "x" * 12, "../../etc/pa", "abc def ghi", "aaaaaaaaaa+", None, 12345]
)
async def test_junk_video_ids_never_reach_yt_dlp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, video_id: Any
) -> None:
    def explode(params: dict[str, Any]) -> Any:
        raise AssertionError("yt-dlp must not be touched")

    monkeypatch.setattr(ytdlp, "create_ydl", explode)
    out = tmp_path / "out"
    with pytest.raises(NotAcquirable, match="not a YouTube video id"):
        await download_youtube_audio(
            video_id, out, settings=SETTINGS, run_sync=thread_runner, log=LOG
        )
    with pytest.raises(NotAcquirable):
        await extract_youtube_info(video_id, settings=SETTINGS, run_sync=thread_runner, log=LOG)
    assert not out.exists()


# --------------------------------------------------------------------------------------
# Real yt-dlp, network cut out
# --------------------------------------------------------------------------------------


class SlowBody(io.BytesIO):
    """A response body that hands out small blocks slowly, like a throttled stream."""

    def __init__(self, data: bytes, delay: float, block: int = 64) -> None:
        super().__init__(data)
        self.delay = delay
        self.block = block

    def read(self, size: int | None = -1, /) -> bytes:
        if self.delay:
            time.sleep(self.delay)
            size = self.block if size is None or size < 0 else min(size, self.block)
        return super().read(size)


_ITAG_RE = re.compile(r"[?&]itag=([\w-]+)")
_HTTP_RANGE_RE = re.compile(r"bytes=(\d+)-(\d*)")


@pytest.fixture
def offline_ydl(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Any]:
    yt_dlp = pytest.importorskip("yt_dlp")
    from yt_dlp.networking.common import Response

    class OfflineYDL(yt_dlp.YoutubeDL):  # type: ignore[misc,name-defined]
        canned: ClassVar[dict[str, Any]] = {}
        sources: ClassVar[dict[str, Path]] = {}
        downloads: ClassVar[list[str]] = []
        # Network mode: yt-dlp's own HTTP downloader runs and fetches through urlopen().
        network: ClassVar[bool] = False
        read_delay: ClassVar[float] = 0.0  # seconds per block of the fake stream
        requests: ClassVar[list[str]] = []

        def extract_info(self, url: str, download: bool = True, *args: Any, **kw: Any) -> Any:
            assert not download, "the resolver must look at the pick before downloading"
            assert url == WATCH_URL + VIDEO_ID
            return self.process_ie_result(copy.deepcopy(self.canned), download=False)

        def dl(self, name: str, info: dict[str, Any], *args: Any, **kw: Any) -> Any:
            self.downloads.append(info["format_id"])
            if self.network:
                return super().dl(name, info, *args, **kw)
            # The network: copy the fixture for the chosen format to where yt-dlp writes.
            shutil.copyfile(self.sources[info["format_id"]], name)
            return True, True

        def urlopen(self, req: Any) -> Any:
            # Only the stream URLs of the canned formats are ever fetched (by itag).
            url = req if isinstance(req, str) else req.url
            itag = _ITAG_RE.search(url)
            assert itag is not None and self.network, url
            data = self.sources[itag[1]].read_bytes()
            asked = None if isinstance(req, str) else req.headers.get("Range")
            self.requests.append(f"{itag[1]} {asked}")
            span = _HTTP_RANGE_RE.fullmatch(asked or "")
            start = int(span[1]) if span else 0
            end = min(int(span[2]), len(data) - 1) if span and span[2] else len(data) - 1
            body = data[start : end + 1]
            headers = {"Content-Length": str(len(body)), "Content-Type": "audio/mp4"}
            if span:
                headers["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            return Response(
                SlowBody(body, self.read_delay), url, headers, status=206 if span else 200
            )

    def install(
        sources: dict[str, Path],
        *,
        info: dict[str, Any] | None = None,
        network: bool = False,
        read_delay: float = 0.0,
    ) -> type:
        OfflineYDL.canned = load_info() if info is None else info
        OfflineYDL.sources = sources
        OfflineYDL.downloads = []
        OfflineYDL.network = network
        OfflineYDL.read_delay = read_delay
        OfflineYDL.requests = []
        monkeypatch.setattr(ytdlp, "create_ydl", OfflineYDL)
        return OfflineYDL

    return install


@needs_ffmpeg
async def test_offline_default_format_picks_stereo_aac(
    tmp_path: Path, offline_ydl: Callable[..., Any]
) -> None:
    ydl_class = offline_ydl({"140": AUDIO / "tone.m4a"})
    acquired = await download(tmp_path)
    assert ydl_class.downloads == ["140"]  # not 251 (Opus) and not a DRC or 5.1 variant
    assert acquired.ext == "m4a" and acquired.transcoded is False
    audio = mutagen.File(acquired.path)
    assert audio is not None and audio.info.length > 1.5
    assert [p.name for p in files_under(tmp_path)] == [f"{VIDEO_ID}.m4a"]


@needs_ffmpeg
@pytest.mark.parametrize(("target", "codec"), [("m4a", "aac"), ("mp3", "mp3")])
async def test_offline_opus_pick_is_transcoded_by_ffmpeg(
    tmp_path: Path, offline_ydl: Callable[..., Any], target: str, codec: str
) -> None:
    ydl_class = offline_ydl({"251": YT_FIXTURES / "tone.webm"})
    settings = YtDlpSettings(js_runtimes=[], format="bestaudio[ext=webm]", transcode_to=target)
    acquired = await download(tmp_path, settings)
    assert ydl_class.downloads == ["251"]
    assert acquired.ext == target and acquired.transcoded is True and acquired.codec == codec
    assert acquired.path.suffix == f".{target}"
    audio = mutagen.File(acquired.path)
    assert audio is not None and 1.5 < audio.info.length < 2.5
    assert acquired.duration_s == pytest.approx(audio.info.length)
    assert [p.suffix for p in files_under(tmp_path)] == [f".{target}"]  # the WebM is gone


@needs_ffmpeg
async def test_offline_download_through_yt_dlps_own_downloader(
    tmp_path: Path, offline_ydl: Callable[..., Any]
) -> None:
    ydl_class = offline_ydl({"140": AUDIO / "tone.m4a"}, network=True)
    acquired = await download(tmp_path)
    assert ydl_class.downloads == ["140"]
    # YouTube's DASH audio comes in 10 MiB Range requests; this stream needs only one.
    assert len(ydl_class.requests) == 1 and ydl_class.requests[0].startswith("140 bytes=0-")
    assert acquired.ext == "m4a" and acquired.transcoded is False
    audio = mutagen.File(acquired.path)
    assert audio is not None and audio.info.length > 1.5
    assert [p.name for p in files_under(tmp_path)] == [f"{VIDEO_ID}.m4a"]


async def test_offline_cancel_stops_yt_dlps_own_downloader(
    tmp_path: Path, offline_ydl: Callable[..., Any], worker: Worker
) -> None:
    # About 1.5 s of slow stream, so the caller gives up in the middle of it.
    ydl_class = offline_ydl({"140": AUDIO / "tone.m4a"}, network=True, read_delay=0.01)
    task = asyncio.create_task(download(tmp_path, YtDlpSettings(js_runtimes=[], timeout_s=60)))
    await wait_until(lambda: ydl_class.requests)
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await asyncio.to_thread(worker.done.wait, 10.0)
    # The progress hook stopped yt-dlp's HTTP downloader mid-stream and the error came
    # through yt-dlp unchanged; the thread removed the partial file.
    assert [str(e) for e in worker.errors] == ["download cancelled"]
    assert files_under(tmp_path) == []


async def test_offline_max_filesize_abort_by_yt_dlps_own_downloader(
    tmp_path: Path, offline_ydl: Callable[..., Any]
) -> None:
    info = load_info()
    for fmt in info["formats"]:
        fmt["filesize"] = None  # unknown up front: only the Content-Length tells
        fmt["filesize_approx"] = 500
    sources = {"139": AUDIO / "tone.m4a", "140": AUDIO / "tone.m4a"}
    ydl_class = offline_ydl(sources, info=info, network=True)
    with pytest.raises(NotAcquirable, match="larger than the 1000-byte limit"):
        await download(tmp_path, YtDlpSettings(js_runtimes=[], max_filesize=1000))
    assert ydl_class.downloads == ["140"] and len(ydl_class.requests) == 1
    assert files_under(tmp_path) == []


async def test_offline_eager_extraction_options(
    offline_ydl: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=LOG.name)
    offline_ydl({})
    created: list[dict[str, Any]] = []
    real_create = ytdlp.create_ydl

    def capture(params: dict[str, Any]) -> Any:
        created.append(params)
        return real_create(params)

    monkeypatch.setattr(ytdlp, "create_ydl", capture)
    info = await extract_youtube_info(VIDEO_ID, settings=SETTINGS, run_sync=thread_runner, log=LOG)
    (params,) = created
    assert params["skip_download"] is True
    assert params["format"] == "bestaudio/best"
    assert params["extractor_args"] == {"youtube": {"skip": ["hls", "dash"]}}
    fmt = pick_eager_format(info)
    assert fmt is not None and (fmt.format_id, fmt.size) == ("140", 2430774)
    complaints = [r.getMessage() for r in caplog.records if "yt-dlp warning" in r.getMessage()]
    assert complaints == []


# --------------------------------------------------------------------------------------
# Resolver: prepare
# --------------------------------------------------------------------------------------


class FakeFill:
    def __init__(
        self, cache: FakeAudioCache, ref: str, size: int, ext: AudioExt, source: str, via: str
    ) -> None:
        self.cache = cache
        self.ref = ref
        self._size = size
        self.ext = ext
        self.origin = source
        self.via = via
        self.buf = bytearray()
        self.state = "open"
        self.abort_reason: str | None = None
        self.source = SimpleNamespace(size=size, ext=ext, mime=MIME_TYPES[ext], locator={})

    @property
    def size(self) -> int:
        return self._size

    @property
    def written(self) -> int:
        return len(self.buf)

    async def write(self, chunk: bytes) -> None:
        if self.state != "open":
            raise SourceChanged(f"fill is {self.state}")
        self.buf += chunk
        if len(self.buf) > self._size:
            raise SourceChanged("more bytes than promised")

    async def finish(self) -> CachedAudio:
        if len(self.buf) != self._size:
            self.state = "aborted"
            raise SourceChanged(f"{len(self.buf)} bytes written, {self._size} promised")
        self.state = "done"
        self.cache.completed[self.ref] = bytes(self.buf)
        return CachedAudio(
            sha256="0" * 64,
            path=self.cache.root / "filled",
            size=self._size,
            ext=self.ext,
            source=self.origin,
            acquired_at=datetime.now(UTC),
        )

    async def abort(self, reason: str) -> None:
        self.state = "aborted"
        self.abort_reason = reason


class FakeAudioCache:
    """Just enough of AudioCacheAPI for the resolver."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.sources: dict[str, Any] = {}
        self.completed: dict[str, bytes] = {}
        self.fills: dict[str, FakeFill] = {}
        self.store_calls: list[dict[str, Any]] = []
        self.store_error: Exception | None = None
        self.work_dirs: list[Path] = []

    @property
    def work_root(self) -> Path:
        return self.root / "work"

    def work_dir(self) -> Path:
        # Like the real cache: a new, empty directory per call, which the caller removes.
        self.work_root.mkdir(parents=True, exist_ok=True)
        path = Path(tempfile.mkdtemp(prefix="w-", dir=self.work_root))
        self.work_dirs.append(path)
        return path

    async def lookup(self, track_ref: str) -> Any:
        if track_ref in self.sources:
            return self.sources[track_ref]
        fill = self.fills.get(track_ref)
        if fill is not None and fill.state in ("open", "done"):
            return fill.source
        return None

    async def info(self, track_ref: str) -> CachedAudio | None:
        return None

    async def store(
        self,
        track_ref: str,
        file: Path,
        *,
        ext: AudioExt,
        source: str,
        via: str,
        confidence: float = 1.0,
        meta: Any = None,
    ) -> CachedAudio:
        data = await asyncio.to_thread(file.read_bytes)
        self.store_calls.append(
            {
                "ref": track_ref,
                "file": file,
                "ext": ext,
                "source": source,
                "via": via,
                "data": data,
                "meta": meta,
            }
        )
        if self.store_error is not None:
            raise self.store_error
        target = self.root / "files" / f"{len(self.store_calls)}.{ext}"
        await asyncio.to_thread(target.parent.mkdir, parents=True, exist_ok=True)
        await asyncio.to_thread(shutil.move, file, target)
        self.sources[track_ref] = FileAudioSource(target, size=len(data), ext=ext)
        return CachedAudio(
            sha256="0" * 64,
            path=target,
            size=len(data),
            ext=ext,
            source=source,
            acquired_at=datetime.now(UTC),
        )

    async def link(self, track_ref: str, sha256: str, *, via: str, confidence: float = 1.0) -> None:
        raise NotImplementedError

    async def begin_fill(
        self, track_ref: str, *, size: int, ext: AudioExt, source: str, via: str, **_: Any
    ) -> FakeFill:
        fill = FakeFill(self, track_ref, size, ext, source, via)
        self.fills[track_ref] = fill
        return fill

    async def reopen(self, locator: dict[str, Any]) -> Any:
        return None


async def make_resolver(
    tmp_path: Path, *, settings: Any = None, cache: FakeAudioCache | None = None
) -> YtDlpResolver:
    base = make_resolver_context("ytdlp", ResolveConfig(), tmp_path / "data")
    ctx: ResolverContext = dataclasses.replace(base, settings=settings, audio_cache=cache)
    resolver = YtDlpResolver()
    await resolver.start(ctx)
    return resolver


@pytest.fixture
def cache(tmp_path: Path) -> FakeAudioCache:
    return FakeAudioCache(tmp_path / "cache")


def test_handles_only_youtube_video_ids() -> None:
    resolver = YtDlpResolver()
    assert resolver.handles(youtube_track())
    assert not resolver.handles(youtube_track("not-an-id"))
    assert not resolver.handles(Track(provider="spotify", key=VIDEO_ID, title="x"))
    assert not resolver.handles(Track(provider="local", key="a/b.mp3", title="x"))


async def test_resolve_has_nothing(tmp_path: Path, cache: FakeAudioCache) -> None:
    resolver = await make_resolver(tmp_path, cache=cache)
    assert await resolver.resolve(youtube_track()) is None


async def test_prepare_downloads_and_stores(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=cache)
    await resolver.prepare(youtube_track())
    (call,) = cache.store_calls
    assert call["ref"] == REF
    assert call["ext"] == "m4a"
    assert call["source"] == f"ytdlp:{VIDEO_ID}:140"
    assert call["via"] == "ytdlp"
    assert call["data"] == (AUDIO / "tone.m4a").read_bytes()
    (work,) = cache.work_dirs
    assert work in call["file"].parents  # in a subdirectory of the cache's work dir
    assert not work.exists()  # the work dir it was given is removed, job dir and all
    assert list(cache.work_root.iterdir()) == []
    # yt-dlp's own cache lives in the resolver's data directory.
    assert script.instances[0].params["cachedir"] == str(tmp_path / "data" / "yt-dlp-cache")

    # Already cached: returns at once, without yt-dlp.
    await resolver.prepare(youtube_track())
    assert len(script.instances) == 1
    assert len(cache.store_calls) == 1


async def test_prepare_is_single_flight(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    block = threading.Event()
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a", block=block)
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=cache)
    try:
        first = asyncio.create_task(resolver.prepare(youtube_track()))
        second = asyncio.create_task(resolver.prepare(youtube_track()))
        for _ in range(500):
            if any(c[0] == "process_ie_result" for c in script.calls):
                break
            await asyncio.sleep(0.01)
        block.set()
        await asyncio.wait_for(asyncio.gather(first, second), 10)
    finally:
        block.set()
    assert len(script.instances) == 1
    assert len(cache.store_calls) == 1


async def test_prepare_cleans_the_work_dir_on_failure(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    scripted(extract_error=Exception("ERROR: [youtube] abc: Video unavailable"))
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=cache)
    with pytest.raises(NotAcquirable):
        await resolver.prepare(youtube_track())
    assert len(cache.work_dirs) == 1
    assert list(cache.work_root.iterdir()) == []

    # A failure in store() still removes the downloaded file.
    scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    cache.store_error = NotAcquirable("too big for the cache")
    with pytest.raises(NotAcquirable, match="too big"):
        await resolver.prepare(youtube_track())
    assert len(cache.work_dirs) == 2
    assert len(cache.store_calls) == 1
    assert list(cache.work_root.iterdir()) == []


async def test_prepare_needs_an_audio_cache(tmp_path: Path) -> None:
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=None)
    with pytest.raises(NotAcquirable, match="no audio cache"):
        await resolver.prepare(youtube_track())


async def test_prepare_refuses_other_tracks(tmp_path: Path, cache: FakeAudioCache) -> None:
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=cache)
    with pytest.raises(NotAcquirable):
        await resolver.prepare(Track(provider="spotify", key="spotify:track:1", title="x"))


async def test_settings_default_and_validation(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    script = scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    resolver = await make_resolver(tmp_path / "a", settings=None, cache=cache)
    assert resolver.settings == YtDlpSettings()
    await resolver.prepare(youtube_track())
    assert script.instances[0].params["format"] == YtDlpSettings().format

    raw = await make_resolver(tmp_path / "b", settings={"transcode_to": "mp3"}, cache=cache)
    assert raw.settings.transcode_to == "mp3"
    with pytest.raises(ValueError, match="unknown_key"):
        await make_resolver(tmp_path / "c", settings={"unknown_key": 1}, cache=cache)


# --------------------------------------------------------------------------------------
# Eager mode
# --------------------------------------------------------------------------------------

STREAM_URL = "https://rr1---sn-test.googlevideo.invalid/videoplayback?itag=140"
_RANGE_RE = re.compile(r"bytes=(\d+)-(\d+)")


@dataclass
class RangeServer:
    data: bytes
    total: int | None = None  # what Content-Range claims; default len(data)
    fail_first: int | None = None  # answer the first request with this status
    fail_at: dict[int, int] = field(default_factory=dict)  # request number (1-based) -> status
    hold: asyncio.Event | None = None  # stall every request after the first until set
    requests: list[httpx.Request] = field(default_factory=list)
    client_threads: list[str] = field(default_factory=list)  # where clients were created

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail_first is not None and len(self.requests) == 1:
            return httpx.Response(self.fail_first)
        if self.hold is not None and len(self.requests) > 1:
            await self.hold.wait()
        if len(self.requests) in self.fail_at:
            return httpx.Response(self.fail_at[len(self.requests)])
        match = _RANGE_RE.fullmatch(request.headers.get("range", ""))
        assert match is not None
        start, end = int(match[1]), min(int(match[2]), len(self.data) - 1)
        total = len(self.data) if self.total is None else self.total
        return httpx.Response(
            206,
            content=self.data[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{total}"},
        )


def eager_info(size: int | None) -> dict[str, Any]:
    info = load_info()
    for fmt in info["formats"]:
        if fmt["format_id"] == "140":
            fmt["url"] = STREAM_URL
            fmt["filesize"] = size
    return info


@pytest.fixture
def range_server(monkeypatch: pytest.MonkeyPatch) -> Callable[..., RangeServer]:
    def install(server: RangeServer) -> RangeServer:
        def create(settings: YtDlpSettings) -> httpx.AsyncClient:
            server.client_threads.append(threading.current_thread().name)
            return httpx.AsyncClient(transport=httpx.MockTransport(server), trust_env=False)

        monkeypatch.setattr(ytdlp, "create_stream_client", create)
        return server

    return install


EAGER = YtDlpSettings(js_runtimes=[], eager=True)
TONE = (AUDIO / "tone.m4a").read_bytes()


async def wait_for_state(fill: FakeFill, timeout: float = 10.0) -> str:
    await wait_until(lambda: fill.state != "open", timeout)
    return fill.state


async def test_eager_streams_an_exact_size_fill(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ytdlp, "EAGER_RANGE_BYTES", 4000)
    script = scripted(info=eager_info(len(TONE)))
    server = range_server(RangeServer(TONE))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    source = await resolver.eager(youtube_track(), 3.0)
    fill = cache.fills[REF]
    assert source is fill.source
    assert source.size == len(TONE) and source.ext == "m4a"
    assert (fill.size, fill.ext, fill.origin, fill.via) == (
        len(TONE),
        "m4a",
        f"ytdlp:{VIDEO_ID}:140",
        "ytdlp",
    )
    assert await wait_for_state(fill) == "done"
    assert cache.completed[REF] == TONE
    ranges = [r.headers["range"] for r in server.requests]
    assert ranges == ["bytes=0-3999", "bytes=4000-7999", f"bytes=8000-{len(TONE) - 1}"]
    for request in server.requests:
        assert str(request.url) == STREAM_URL
        assert request.headers["user-agent"].startswith("Mozilla/5.0")
        assert request.headers["accept-encoding"] == "identity"
    # Extraction only: nothing was downloaded through yt-dlp, and no manifests were fetched.
    assert [c[0] for c in script.calls] == ["extract_info"]
    (ydl,) = script.instances
    assert ydl.params["skip_download"] is True
    assert ydl.params["extractor_args"] == {"youtube": {"skip": ["hls", "dash"]}}
    # The HTTP client (TLS setup reads the CA bundle) was built off the event loop's thread.
    assert len(server.client_threads) == 1
    assert server.client_threads[0] != threading.current_thread().name
    await resolver.stop()


async def test_eager_needs_an_exact_size(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
) -> None:
    info = load_info()
    for fmt in info["formats"]:
        fmt["filesize"] = None  # only filesize_approx left
    scripted(info=info)
    server = range_server(RangeServer(TONE))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    assert await resolver.eager(youtube_track(), 3.0) is None
    assert cache.fills == {}
    assert server.requests == []


async def test_eager_is_off_by_default(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script]
) -> None:
    script = scripted(info=eager_info(len(TONE)))
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=cache)
    assert YtDlpSettings().eager is False
    assert await resolver.eager(youtube_track(), 3.0) is None
    assert script.instances == []
    # Enabled, but no budget to spend (NaN included): nothing is started either.
    enabled = await make_resolver(tmp_path / "enabled", settings=EAGER, cache=cache)
    for budget in (0.0, -1.0, float("nan")):
        assert await enabled.eager(youtube_track(), budget) is None
    assert await enabled.eager(youtube_track("not-an-id"), 3.0) is None
    assert await YtDlpResolver().eager(youtube_track(), 3.0) is None  # never started
    assert script.instances == []


async def test_eager_over_budget_returns_none(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script]
) -> None:
    script = scripted(info=eager_info(len(TONE)), extract_delay=1.0)
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    started = time.monotonic()
    assert await resolver.eager(youtube_track(), 0.6) is None
    assert time.monotonic() - started < 0.9
    assert cache.fills == {}
    await asyncio.sleep(1.0)  # let the abandoned extraction thread finish
    assert [c[0] for c in script.calls] == ["extract_info"]
    assert cache.fills == {}  # its late result started nothing
    await resolver.stop()


async def test_eager_returns_what_the_cache_has(
    tmp_path: Path, cache: FakeAudioCache, scripted: Callable[..., Script]
) -> None:
    script = scripted(info=eager_info(len(TONE)))
    cached = FileAudioSource(AUDIO / "tone.m4a", size=len(TONE), ext="m4a")
    cache.sources[REF] = cached
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    assert await resolver.eager(youtube_track(), 3.0) is cached
    assert script.instances == []


@pytest.mark.parametrize(
    ("server", "reason"),
    [
        (RangeServer(TONE, total=len(TONE) + 1), "promised"),
        (RangeServer(TONE, fail_first=403), "403"),
        (RangeServer(TONE, fail_first=416), "416"),
    ],
)
async def test_eager_fill_aborts_on_a_bad_stream(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    server: RangeServer,
    reason: str,
) -> None:
    scripted(info=eager_info(len(TONE)))
    range_server(server)
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    # The mock fails at once, so the fill may already be gone (None) when eager() looks.
    source = await resolver.eager(youtube_track(), 3.0)
    fill = cache.fills[REF]
    assert source is None or source is fill.source
    assert await wait_for_state(fill) == "aborted"
    assert fill.abort_reason is not None and reason in fill.abort_reason
    assert REF not in cache.completed
    await resolver.stop()


async def test_eager_fill_retries_a_server_error(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
) -> None:
    scripted(info=eager_info(len(TONE)))
    server = range_server(RangeServer(TONE, fail_first=503))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    assert await resolver.eager(youtube_track(), 3.0) is not None
    assert await wait_for_state(cache.fills[REF]) == "done"
    assert cache.completed[REF] == TONE
    assert len(server.requests) == 2
    await resolver.stop()


async def test_stop_aborts_a_running_fill(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ytdlp, "EAGER_RANGE_BYTES", 4000)
    scripted(info=eager_info(len(TONE)))
    hold = asyncio.Event()
    range_server(RangeServer(TONE, hold=hold))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    assert await resolver.eager(youtube_track(), 3.0) is not None
    fill = cache.fills[REF]
    for _ in range(200):
        if fill.written:
            break
        await asyncio.sleep(0.01)
    assert fill.written == 4000
    await resolver.stop()
    assert fill.state == "aborted" and fill.abort_reason == "cancelled"


async def test_prepare_waits_for_an_eager_fill_instead_of_downloading(
    tmp_path: Path,
    cache: FakeAudioCache,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ytdlp, "EAGER_RANGE_BYTES", 4000)
    script = scripted(info=eager_info(len(TONE)), source=AUDIO / "tone.m4a")
    hold = asyncio.Event()
    range_server(RangeServer(TONE, hold=hold))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=cache)
    assert await resolver.eager(youtube_track(), 3.0) is not None
    preparing = asyncio.create_task(resolver.prepare(youtube_track()))
    await asyncio.sleep(0.05)
    assert not preparing.done()
    hold.set()
    await asyncio.wait_for(preparing, 10)
    assert cache.completed[REF] == TONE
    assert [c[0] for c in script.calls] == ["extract_info"]  # no second, full download
    assert cache.store_calls == []
    await resolver.stop()


# --------------------------------------------------------------------------------------
# With the real audio cache (hub/resolve/audio_cache.py) on a real database
# --------------------------------------------------------------------------------------


@pytest.fixture
async def real_cache(tmp_path: Path) -> AsyncIterator[Any]:
    # Imported here, so the rest of this module does not depend on that module.
    from hub.resolve.audio_cache import AudioCache
    from hub.storage.db import Database

    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    audio = AudioCache(db, tmp_path / "audio", FakeClock())
    await audio.start()
    try:
        yield audio
    finally:
        await audio.close()
        await db.close()


async def read_all(source: Any, start: int = 0) -> bytes:
    return b"".join([chunk async for chunk in source.open_range(start, source.size - 1)])


async def test_prepare_into_the_real_audio_cache(
    tmp_path: Path, real_cache: Any, scripted: Callable[..., Script], no_transcoder: None
) -> None:
    scripted(info=picked("140"), source=AUDIO / "tone.m4a")
    resolver = await make_resolver(tmp_path, settings=SETTINGS, cache=real_cache)
    await resolver.prepare(youtube_track())
    source = await real_cache.lookup(REF)
    assert isinstance(source, FileAudioSource)
    assert (source.size, source.ext) == (len(TONE), "m4a")
    assert await read_all(source) == TONE
    cached = await real_cache.info(REF)
    assert cached is not None and cached.source == f"ytdlp:{VIDEO_ID}:140"
    assert cached.sha256 == hashlib.sha256(TONE).hexdigest()
    assert list((tmp_path / "audio" / ".work").iterdir()) == []  # no work dir left behind
    await resolver.stop()


async def test_eager_fill_is_served_progressively_by_the_real_audio_cache(
    tmp_path: Path,
    real_cache: Any,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ytdlp, "EAGER_RANGE_BYTES", 4000)
    scripted(info=eager_info(len(TONE)))
    hold = asyncio.Event()
    range_server(RangeServer(TONE, hold=hold))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=real_cache)
    try:
        source = await resolver.eager(youtube_track(), 3.0)
        assert source is not None
        assert (source.size, source.ext, source.mime) == (len(TONE), "m4a", "audio/mp4")
        received = bytearray()
        arrived = asyncio.Event()

        async def read() -> None:
            async for chunk in source.open_range(0, source.size - 1):
                received.extend(chunk)
                arrived.set()

        reader = asyncio.create_task(read())
        await asyncio.wait_for(arrived.wait(), 5)
        await asyncio.sleep(0.05)
        # Only the first range has arrived: the reader has exactly that and waits for more.
        assert bytes(received) == TONE[:4000]
        assert not reader.done()
        tail = asyncio.create_task(read_all(source, 8000))
        hold.set()
        await asyncio.wait_for(reader, 10)
        assert bytes(received) == TONE
        assert await asyncio.wait_for(tail, 10) == TONE[8000:]

        # Published and verified: from now on the cache serves the complete file.
        async def published() -> FileAudioSource | None:
            current = await real_cache.lookup(REF)
            return current if isinstance(current, FileAudioSource) else None

        complete = await wait_until(published)
        assert complete.size == len(TONE)
        cached = await real_cache.info(REF)
        assert cached is not None and cached.source == f"ytdlp:{VIDEO_ID}:140"
        assert cached.sha256 == hashlib.sha256(TONE).hexdigest()
    finally:
        await resolver.stop()


async def test_failed_eager_fill_with_the_real_audio_cache(
    tmp_path: Path,
    real_cache: Any,
    scripted: Callable[..., Script],
    range_server: Callable[..., RangeServer],
    monkeypatch: pytest.MonkeyPatch,
    no_transcoder: None,
) -> None:
    monkeypatch.setattr(ytdlp, "EAGER_RANGE_BYTES", 4000)
    # One info for both paths: the format list for eager, format 140 picked for prepare.
    scripted(info=picked("140", eager_info(len(TONE))), source=AUDIO / "tone.m4a")
    hold = asyncio.Event()
    range_server(RangeServer(TONE, hold=hold, fail_at={2: 403}))
    resolver = await make_resolver(tmp_path, settings=EAGER, cache=real_cache)
    try:
        source = await resolver.eager(youtube_track(), 3.0)
        assert source is not None
        reader = asyncio.create_task(read_all(source))
        await asyncio.sleep(0.05)
        hold.set()  # the second range is refused: the fill is aborted
        with pytest.raises(SourceChanged):
            await asyncio.wait_for(reader, 10)

        async def gone() -> bool:
            return await real_cache.lookup(REF) is None

        await wait_until(gone)
        # The normal path takes over with a full download through yt-dlp.
        await resolver.prepare(youtube_track())
        complete = await real_cache.lookup(REF)
        assert isinstance(complete, FileAudioSource)
        assert await read_all(complete) == TONE
        partials = tmp_path / "audio" / ".partial"
        await wait_until(lambda: not any(partials.iterdir()))  # the aborted fill's file
    finally:
        await resolver.stop()


# --------------------------------------------------------------------------------------
# Eager helpers: stream_into_fill and pick_eager_format
# --------------------------------------------------------------------------------------


async def test_stream_into_fill_resumes_a_short_response() -> None:
    data = bytes(range(256)) * 40
    sent: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        match = _RANGE_RE.fullmatch(request.headers["range"])
        assert match is not None
        start, end = int(match[1]), int(match[2])
        sent.append(f"{start}-{end}")
        body = data[start : end + 1]
        if len(sent) == 1:
            body = body[:1000]  # the connection drops early
        return httpx.Response(
            206, content=body, headers={"Content-Range": f"bytes {start}-{end}/{len(data)}"}
        )

    fill = FakeFill(FakeAudioCache(Path(".")), REF, len(data), "m4a", "x", "ytdlp")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        await stream_into_fill(client, fill, url=STREAM_URL, headers={}, size=len(data))
    assert bytes(fill.buf) == data
    assert sent == [f"0-{len(data) - 1}", f"1000-{len(data) - 1}"]


async def test_stream_into_fill_accepts_a_whole_body_answer() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=TONE)

    fill = FakeFill(FakeAudioCache(Path(".")), REF, len(TONE), "m4a", "x", "ytdlp")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        await stream_into_fill(client, fill, url=STREAM_URL, headers={}, size=len(TONE))
    assert bytes(fill.buf) == TONE


async def test_stream_into_fill_refuses_extra_bytes() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=TONE + b"extra")

    fill = FakeFill(FakeAudioCache(Path(".")), REF, len(TONE), "m4a", "x", "ytdlp")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(AcquisitionFailed):
            await stream_into_fill(client, fill, url=STREAM_URL, headers={}, size=len(TONE))
    assert fill.written <= len(TONE)


def test_pick_eager_format_on_recorded_formats() -> None:
    info = load_info()
    fmt = pick_eager_format(info)
    assert fmt is not None
    assert fmt.format_id == "140"  # stereo AAC; not 140-drc, 139 (HE-AAC) or any Opus
    assert fmt.size == 2430774
    assert fmt.acodec == "mp4a.40.2"
    assert fmt.http_headers["User-Agent"].startswith("Mozilla/5.0")
    smaller = pick_eager_format(info, max_size=2_000_000)
    assert smaller is not None and smaller.format_id == "139"
    assert pick_eager_format(info, max_size=100) is None
    assert pick_eager_format({**info, "live_status": "is_live"}) is None


def test_pick_eager_format_prefers_stereo_and_skips_unsuitable_streams() -> None:
    base = {"vcodec": "none", "protocol": "https", "url": STREAM_URL, "ext": "m4a"}
    stereo = {**base, "format_id": "140", "acodec": "mp4a.40.2", "audio_channels": 2}
    surround = {**base, "format_id": "258", "acodec": "mp4a.40.2", "audio_channels": 6}
    formats = [
        {**stereo, "filesize": 1000},
        {**surround, "filesize": 3000},  # later means better to yt-dlp, but 5.1
        {**stereo, "format_id": "140-drc", "filesize": 1000, "format_note": "medium, DRC"},
        {**base, "format_id": "328", "acodec": "ec-3", "filesize": 3000},
        {**base, "format_id": "251", "ext": "webm", "acodec": "opus", "filesize": 900},
        {**stereo, "format_id": "hls", "protocol": "m3u8_native", "filesize": 5000},
        {**stereo, "format_id": "approx", "filesize": None, "filesize_approx": 5000},
        {**stereo, "format_id": "drm", "filesize": 5000, "has_drm": True},
    ]
    fmt = pick_eager_format({"formats": formats})
    assert fmt is not None and fmt.format_id == "140"
    assert pick_eager_format({"formats": formats[3:]}) is None


# --------------------------------------------------------------------------------------
# Live (YouTube): pytest --live
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_download_creative_commons_video(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    log = logging.getLogger("test.ytdlp.live")
    caplog.set_level(logging.DEBUG, logger=log.name)
    acquired = await download_youtube_audio(
        VIDEO_ID,
        tmp_path / "out",
        settings=YtDlpSettings(),
        run_sync=thread_runner,
        log=log,
        cache_dir=tmp_path / "yt-dlp-cache",
    )
    assert acquired.ext == "m4a"
    assert acquired.transcoded is False
    assert 0 < acquired.size <= MAX_FILE_SIZE
    audio = await asyncio.to_thread(mutagen.File, acquired.path)
    assert audio is not None and audio.info.length > 100
    runtimes = {
        m.group(1)
        for r in caplog.records
        if (m := re.search(r"Solving JS challenges using (\w+)", r.getMessage()))
    }
    print(f"\nlive download: {acquired}; JS challenge runtime(s): {sorted(runtimes) or 'none'}")


@pytest.mark.live
async def test_live_eager_extraction_has_an_exact_size() -> None:
    settings = YtDlpSettings()
    started = time.monotonic()
    info = await extract_youtube_info(
        VIDEO_ID, settings=settings, run_sync=thread_runner, log=LOG, timeout=60
    )
    took = time.monotonic() - started
    assert "Creative Commons" in (info.get("license") or "")
    fmt = pick_eager_format(info)
    assert fmt is not None and fmt.size > 0
    async with ytdlp.create_stream_client(settings) as client:
        resp = await client.get(
            fmt.url,
            headers={**fmt.http_headers, "Range": "bytes=0-1023", "Accept-Encoding": "identity"},
        )
    assert resp.status_code == 206
    assert resp.headers["content-range"] == f"bytes 0-1023/{fmt.size}"
    assert len(resp.content) == 1024
    assert resp.content[4:8] == b"ftyp"
    print(f"\nlive eager pick: format {fmt.format_id}, {fmt.size} bytes, extracted in {took:.2f} s")


@pytest.mark.live
async def test_live_eager_fill_end_to_end(tmp_path: Path, real_cache: Any) -> None:
    """An eager fill into the real audio cache: the exact size up front, the first bytes
    while the rest streams in, then the raw DASH M4A verified and published."""
    settings = YtDlpSettings(eager=True, eager_budget_s=60.0)
    resolver = await make_resolver(tmp_path, settings=settings, cache=real_cache)
    try:
        started = time.monotonic()
        source = await resolver.eager(youtube_track(), 60.0)
        took = time.monotonic() - started
        assert source is not None
        head = b"".join([chunk async for chunk in source.open_range(0, 1023)])
        assert len(head) == 1024 and head[4:8] == b"ftyp"
        async with asyncio.timeout(120):
            while True:
                current = await real_cache.lookup(REF)
                if current is None or isinstance(current, FileAudioSource):
                    break  # failed, or published
                await asyncio.sleep(0.1)
        assert isinstance(current, FileAudioSource)
        assert current.size == source.size  # exactly what was promised up front
        audio = await asyncio.to_thread(mutagen.File, current.path)
        assert audio is not None and audio.info.length > 100
        print(f"\nlive eager fill: {source.size} bytes promised after {took:.2f} s; published")
    finally:
        await resolver.stop()
