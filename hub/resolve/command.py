"""Generic command resolver: acquire audio with an external downloader (phase 2).

Entry point ``hub.resolve.command:CommandResolver``, configured under
``[resolvers.command]``. It lets the user plug in any downloader they are entitled to use,
for example beatportdl for their own Beatport account, without the hub reimplementing it::

    [resolvers.command]
    timeout_s = 900
    [resolvers.command.commands]
    beatport = ["beatportdl", "--output", "{out_dir}", "{web_url}"]

``prepare()`` fills the provider's argv template for the track, runs it in a fresh work
dir from the audio cache (or in ``output_dir``, for tools that cannot be told where to
write), and stores the audio file it produced under the track's ref. The ``cache``
resolver serves it from then on.

Placeholders: ``{provider} {key} {web_url} {isrc} {artist}`` (first artist) ``{artists}``
(all, comma-separated) ``{title} {mix} {album} {label} {query}`` ("artists - title (mix)")
and ``{out_dir}``. ``{{`` and ``}}`` are literal braces.

Track metadata is untrusted (anyone can title a YouTube video). The command never runs
through a shell, so each template element stays exactly one argument whatever the metadata
contains; a value that would start an argument with ``-`` (and turn into an option) is
refused unless the template puts ``--`` before it; and Windows batch files are refused,
because Windows runs them through cmd.exe, which re-parses its arguments.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import shutil
import signal
import stat
import string
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from hub.core.models import Track
from hub.core.text import join_artists, normalize_for_match, sanitize, sanitize_bytes
from hub.resolve.base import (
    MAX_FILE_SIZE,
    SUFFIX_TO_EXT,
    AcquisitionFailed,
    AudioCacheAPI,
    BaseResolver,
    NotAcquirable,
    ResolverContext,
)

RESOLVER_ID = "command"

PLACEHOLDERS: frozenset[str] = frozenset(
    {
        "provider",
        "key",
        "web_url",
        "isrc",
        "artist",
        "artists",
        "title",
        "mix",
        "album",
        "label",
        "query",
        "out_dir",
    }
)

OUTPUT_TAIL_BYTES = 4096  # of stdout and of stderr, for error messages
MIN_REDACTED_LEN = 4  # env values this long or longer are cut from error messages
PIPE_DRAIN_S = 5.0  # after the exit, how long a helper the tool left behind may hold its pipes
KILL_WAIT_S = 10.0
MAX_SCANNED_FILES = 50_000

_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_BATCH_SUFFIXES = frozenset({".bat", ".cmd"})

Piece = tuple[str, str | None]  # literal text, then a placeholder name or None


class CommandSettings(BaseModel):
    """The ``[resolvers.command]`` section."""

    model_config = ConfigDict(extra="forbid")

    # Provider id -> argv template. The first element is the program and takes no
    # placeholders.
    commands: dict[str, list[str]] = Field(default_factory=dict)
    timeout_s: float = Field(default=900.0, gt=0)
    env: dict[str, str] = Field(default_factory=dict)  # added to the hub's environment
    # Watch this directory instead of a fresh temp dir, for tools that cannot be told where
    # to write. Runs that share it take turns, whatever max_parallel says.
    output_dir: Path | None = None
    max_parallel: int = Field(default=1, ge=1)

    @field_validator("commands")
    @classmethod
    def _programs_given(cls, value: dict[str, list[str]]) -> dict[str, list[str]]:
        for provider, argv in value.items():
            if not argv or not argv[0].strip():
                raise ValueError(f"commands.{provider} needs at least the program to run")
        return value


class TemplateError(ValueError):
    """An argv template the resolver cannot use (a config problem)."""


class MissingValue(ValueError):
    """The track has no value for a placeholder the template uses."""

    def __init__(self, field: str) -> None:
        super().__init__(field)
        self.field = field


class UnsafeArgument(ValueError):
    """A metadata value would start an argument with "-"."""


# --------------------------------------------------------------------------------------
# Templates
# --------------------------------------------------------------------------------------


def parse_template(template: Sequence[str]) -> list[list[Piece]]:
    """Split each argument into literal text and placeholders.

    Strict: an unknown placeholder, attribute or index access (``{title.x}``), a conversion
    or format spec (``{title!r}``, ``{title:>9}``), unbalanced braces, or a placeholder in
    the program itself raises ``TemplateError``.
    """
    if not template:
        raise TemplateError("the command is empty")
    parsed: list[list[Piece]] = []
    for index, arg in enumerate(template):
        try:
            items = list(string.Formatter().parse(arg))
        except ValueError as exc:
            raise TemplateError(f"argument {index + 1} ({arg!r}): {exc}") from None
        pieces: list[Piece] = []
        for literal, field, spec, conversion in items:
            if field is None:
                pieces.append((literal, None))
                continue
            if field not in PLACEHOLDERS:
                known = " ".join(f"{{{p}}}" for p in sorted(PLACEHOLDERS))
                raise TemplateError(f"unknown placeholder {{{field}}} in {arg!r}; known: {known}")
            if spec or conversion:
                raise TemplateError(f"{{{field}}} in {arg!r} cannot take a conversion or format")
            if index == 0:
                raise TemplateError("the program (the first element) cannot use placeholders")
            pieces.append((literal, field))
        parsed.append(pieces)
    return parsed


def render_argv(parsed: Sequence[Sequence[Piece]], values: Mapping[str, str | None]) -> list[str]:
    """Fill a parsed template. Each element becomes exactly one argument.

    Raises ``MissingValue`` for a placeholder without a value, and ``UnsafeArgument`` when a
    value would start an argument with ``-`` before any ``--`` element (the program would
    read it as an option).
    """
    argv: list[str] = []
    options_ended = False
    for index, pieces in enumerate(parsed):
        parts: list[str] = []
        for literal, field in pieces:
            parts.append(literal)
            if field is not None:
                value = values.get(field)
                if not value:
                    raise MissingValue(field)
                parts.append(value)
        arg = "".join(parts)
        leading = pieces[0][0] if pieces else ""
        if index > 0 and not options_ended and arg.startswith("-") and not leading.startswith("-"):
            raise UnsafeArgument(
                f"argument {index + 1} would start with '-' and be read as an option;"
                " put '--' before it in the template if the program supports that"
            )
        if [tuple(p) for p in pieces] == [("--", None)]:
            options_ended = True
        argv.append(arg)
    return argv


def _plain(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = _CONTROL_RE.sub("", value).strip()
    return cleaned or None


def placeholder_values(track: Track, out_dir: Path) -> dict[str, str | None]:
    """Placeholder values for ``track``; None (or "") means "the track has none"."""
    artists = join_artists(track.artists) or None
    first = next((a for a in (sanitize(x) for x in track.artists) if a), None)
    title = sanitize(track.title) or None
    mix = sanitize(track.mix) or None
    query = None
    if title:
        query = f"{artists} - {title}" if artists else title
        if mix:
            query = f"{query} ({mix})"
    return {
        "provider": track.provider,
        "key": _plain(track.key),
        "web_url": _plain(track.web_url),
        "isrc": _plain(track.isrc),
        "artist": first,
        "artists": artists,
        "title": title,
        "mix": mix,
        "album": sanitize(track.album) or None,
        "label": sanitize(track.label) or None,
        "query": query,
        "out_dir": os.fspath(out_dir),
    }


# --------------------------------------------------------------------------------------
# Running a command
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout_tail: bytes  # the last OUTPUT_TAIL_BYTES only
    stderr_tail: bytes

    def error_text(self) -> str:
        """The end of stderr (or of stdout when stderr is empty), as one clean line."""
        tail = self.stderr_tail if self.stderr_tail.strip() else self.stdout_tail
        return sanitize_bytes(tail) or "no output"


class _OutputTail(asyncio.SubprocessProtocol):
    """Keeps only the last ``limit`` bytes of stdout and stderr, so a chatty tool cannot
    fill memory, and reports the exit separately from the pipes closing."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self.tails: dict[int, bytearray] = {1: bytearray(), 2: bytearray()}
        self._open_pipes = {1, 2}
        self.exited = asyncio.Event()
        self.pipes_closed = asyncio.Event()

    def pipe_data_received(self, fd: int, data: bytes) -> None:
        tail = self.tails.get(fd)
        if tail is None:
            return
        tail += data
        if len(tail) > self._limit:
            del tail[: len(tail) - self._limit]

    def pipe_connection_lost(self, fd: int, exc: Exception | None) -> None:
        self._open_pipes.discard(fd)
        if not self._open_pipes:
            self.pipes_closed.set()

    def process_exited(self) -> None:
        self.exited.set()


def _spawn_options() -> dict[str, Any]:
    if sys.platform == "win32":
        # No console window per run; its own process group keeps the hub's Ctrl+C out.
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
    # Its own session (and process group), so a timeout can kill the whole tree.
    return {"start_new_session": True}


async def _kill_tree(transport: asyncio.SubprocessTransport, protocol: _OutputTail) -> None:
    """Kill the process and, as far as the platform allows, everything it started."""
    pid = transport.get_pid()
    try:
        if sys.platform == "win32":
            # TerminateProcess ends only the direct child (often a launcher stub). taskkill
            # walks the tree, so it must run while the parent is still alive.
            taskkill = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32"
            with contextlib.suppress(OSError):
                killer = await asyncio.create_subprocess_exec(
                    os.fspath(taskkill / "taskkill.exe"),
                    "/F",
                    "/T",
                    "/PID",
                    str(pid),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=subprocess.CREATE_NO_WINDOW,
                )
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(KILL_WAIT_S):
                        await killer.wait()
        else:
            with contextlib.suppress(OSError):
                os.killpg(pid, signal.SIGKILL)  # the whole session started for it
    finally:
        with contextlib.suppress(OSError):
            transport.kill()
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(KILL_WAIT_S):
            await protocol.exited.wait()


async def run_command(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout: float,
    tail_bytes: int = OUTPUT_TAIL_BYTES,
) -> CommandResult:
    """Run ``argv`` without a shell, stdin closed, keeping the tails of stdout and stderr.

    On timeout (or cancellation) the process tree is killed; a timeout then raises
    ``AcquisitionFailed("timeout")``. ``OSError`` means the program could not start.
    """
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.subprocess_exec(
        lambda: _OutputTail(tail_bytes),
        *argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=cwd,
        env=dict(env),
        **_spawn_options(),
    )
    killed = False
    try:
        try:
            async with asyncio.timeout(timeout):
                await protocol.exited.wait()
        except TimeoutError:
            killed = True
            await _kill_tree(transport, protocol)
            raise AcquisitionFailed("timeout") from None
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(PIPE_DRAIN_S):
                await protocol.pipes_closed.wait()
        code = transport.get_returncode()
        return CommandResult(
            returncode=-1 if code is None else code,
            stdout_tail=bytes(protocol.tails[1]),
            stderr_tail=bytes(protocol.tails[2]),
        )
    finally:
        if not killed and transport.get_returncode() is None:  # cancelled while running
            await _kill_tree(transport, protocol)
        transport.close()


# --------------------------------------------------------------------------------------
# Finding what the command produced
# --------------------------------------------------------------------------------------


def _audio_files(root: Path) -> dict[str, tuple[int, int]]:
    """Regular audio files below ``root``: path -> (size, mtime_ns). Blocking."""
    found: dict[str, tuple[int, int]] = {}
    seen = 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            seen += 1
            if seen > MAX_SCANNED_FILES:
                return found
            if os.path.splitext(name)[1].lower() not in SUFFIX_TO_EXT:
                continue  # also skips the ".part" files of an unfinished download
            path = os.path.join(dirpath, name)
            try:
                st = os.lstat(path)
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode):  # never a symlink: it could point anywhere
                found[path] = (st.st_size, st.st_mtime_ns)
    return found


def _new_audio_files(root: Path, before: Mapping[str, tuple[int, int]]) -> list[tuple[Path, int]]:
    """Audio files created or modified since ``before`` was taken. A snapshot, not a time
    comparison: downloaders often set a file's mtime from the server."""
    return [
        (Path(path), size)
        for path, (size, mtime_ns) in _audio_files(root).items()
        if before.get(path) != (size, mtime_ns)
    ]


def choose_file(files: Sequence[tuple[Path, int]], track: Track) -> Path:
    """The produced file whose name best matches the title (then the mix), else the
    largest."""
    title = set(normalize_for_match(track.title).split())
    mix = set(normalize_for_match(track.mix).split())

    def rank(item: tuple[Path, int]) -> tuple[float, float, int, str]:
        path, size = item
        words = set(normalize_for_match(path.stem).split())
        title_hit = len(title & words) / len(title) if title else 0.0
        mix_hit = len(mix & words) / len(mix) if mix else 0.0
        return title_hit, mix_hit, size, os.fspath(path)

    return max(files, key=rank)[0]


def _remove_tree(path: Path) -> None:
    # A helper the tool left behind may still hold a file open for a moment (Windows).
    for delay in (0.0, 0.1, 0.3, 1.0):
        if delay:
            time.sleep(delay)
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.lexists(path):
            return


def _resolve_program(program: str) -> str:
    found = shutil.which(program)
    if found is None:
        raise TemplateError(f"command not found: {program}")
    if sys.platform == "win32" and Path(found).suffix.lower() in _BATCH_SUFFIXES:
        raise TemplateError(
            f"{program} is a batch file; Windows runs those through cmd.exe, which would"
            " interpret track metadata. Use an .exe, or an interpreter plus a script."
        )
    return found


def _ensure_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


def _settings_from(value: Any) -> CommandSettings:
    if isinstance(value, CommandSettings):
        return value
    return CommandSettings.model_validate(value or {})


# --------------------------------------------------------------------------------------
# The resolver
# --------------------------------------------------------------------------------------


class CommandResolver(BaseResolver):
    """Runs a configured external downloader for a provider's tracks (see the module
    docstring). ``resolve()`` returns None: the ``cache`` resolver serves the result."""

    id = RESOLVER_ID
    config_model = CommandSettings

    def __init__(self) -> None:
        super().__init__()
        self._settings = CommandSettings()
        self._templates: dict[str, list[list[Piece]] | TemplateError] = {}
        self._slots: asyncio.Semaphore | None = None
        self._shared_dir = asyncio.Lock()
        self._output_dir: Path | None = None
        self._reported: set[str] = set()

    async def start(self, ctx: ResolverContext) -> None:
        await super().start(ctx)
        self._settings = _settings_from(ctx.settings)
        self._slots = asyncio.Semaphore(self._settings.max_parallel)
        if self._settings.output_dir is not None:
            self._output_dir = await asyncio.to_thread(_ensure_dir, self._settings.output_dir)
        for provider, template in self._settings.commands.items():
            try:
                self._templates[provider] = parse_template(template)
            except TemplateError as exc:
                self._templates[provider] = exc
                self._report(f"template:{provider}", f"commands.{provider}: {exc}")
        if ctx.audio_cache is None and self._settings.commands:
            ctx.log.warning("no audio cache is configured; the command resolver cannot store")

    def handles(self, track: Track) -> bool:
        return track.provider in self._settings.commands

    async def prepare(self, track: Track) -> None:
        template = self._settings.commands.get(track.provider)
        if template is None:
            raise NotAcquirable(f"no command is configured for {track.provider} tracks")
        parsed = self._templates.get(track.provider)
        if parsed is None:
            try:
                parsed = self._templates[track.provider] = parse_template(template)
            except TemplateError as exc:
                parsed = self._templates[track.provider] = exc
        if isinstance(parsed, TemplateError):
            raise self._report(f"template:{track.provider}", f"commands.{track.provider}: {parsed}")
        cache = self.ctx.audio_cache
        if cache is None:
            raise NotAcquirable("the audio cache is not available")
        try:
            program = await asyncio.to_thread(_resolve_program, template[0])
        except TemplateError as exc:
            raise self._report(f"program:{track.provider}", str(exc)) from None
        name = Path(template[0]).name
        if self._slots is None:
            raise RuntimeError("command resolver used before start()")
        async with self._slots:
            if self._output_dir is not None:
                async with self._shared_dir:
                    await self._run(track, cache, parsed, program, name, self._output_dir, False)
                return
            out_dir = await asyncio.to_thread(cache.work_dir)
            try:
                await self._run(track, cache, parsed, program, name, out_dir, True)
            finally:
                await asyncio.to_thread(_remove_tree, out_dir)

    async def _run(
        self,
        track: Track,
        cache: AudioCacheAPI,
        parsed: list[list[Piece]],
        program: str,
        name: str,
        out_dir: Path,
        fresh: bool,
    ) -> None:
        try:
            argv = render_argv(parsed, placeholder_values(track, out_dir))
        except MissingValue as exc:
            raise NotAcquirable(
                f"{track.ref} has no {exc.field}, which the {track.provider} command needs"
            ) from None
        except UnsafeArgument as exc:
            raise NotAcquirable(f"{track.ref}: {exc}") from None
        argv[0] = program
        before = {} if fresh else await asyncio.to_thread(_audio_files, out_dir)
        log = self.ctx.log
        log.info("running %s for %s", name, track.ref)  # never the argv or env: secrets
        started = time.monotonic()
        try:
            result = await run_command(
                argv, cwd=out_dir, env=self._env(), timeout=self._settings.timeout_s
            )
        except OSError as exc:
            raise self._report(f"exec:{track.provider}", f"cannot run {name}: {exc}") from exc
        if result.returncode != 0:
            raise AcquisitionFailed(
                f"{name} exited with status {result.returncode}: {self._redact(result.error_text())}"
            )
        produced = await asyncio.to_thread(_new_audio_files, out_dir, before)
        usable = [(path, size) for path, size in produced if 0 < size <= MAX_FILE_SIZE]
        if not usable:
            if produced:
                raise NotAcquirable(
                    f"{name} produced no audio file Engine can take (empty, or over"
                    f" {MAX_FILE_SIZE} bytes)"
                )
            raise NotAcquirable("command produced no audio file")
        chosen = choose_file(usable, track)
        ext = SUFFIX_TO_EXT[chosen.suffix.lower()]
        cached = await cache.store(
            track.ref, chosen, ext=ext, source=f"command:{name}", via=self.id
        )
        log.info(
            "%s acquired %s in %.1f s (%d bytes, %s)",
            name,
            track.ref,
            time.monotonic() - started,
            cached.size,
            cached.ext,
        )

    def _redact(self, text: str) -> str:
        """The tool may echo what it was given (a token in an error message); env values
        must never reach a log or a Wanted note. Very short values are left alone."""
        values = {v for value in self._settings.env.values() for v in (value, sanitize(value))}
        for value in sorted(values, key=len, reverse=True):
            if len(value) >= MIN_REDACTED_LEN:
                text = text.replace(value, "***")
        return text

    def _env(self) -> dict[str, str]:
        env = dict(os.environ)
        for key, value in self._settings.env.items():
            if sys.platform == "win32":  # names are case-insensitive there
                for existing in [k for k in env if k.upper() == key.upper()]:
                    del env[existing]
            env[key] = value
        return env

    def _report(self, key: str, message: str) -> NotAcquirable:
        """A config problem: logged once, raised as NotAcquirable every time."""
        if key not in self._reported:
            self._reported.add(key)
            self.ctx.log.warning("[resolvers.command] %s", message)
        return NotAcquirable(message)
