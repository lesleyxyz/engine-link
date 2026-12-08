"""Running and supervising ``hub-edge``, the Go process that speaks EAAS to the players.

``hub run`` starts the edge once the core and the loopback bridge are up, with the
environment of the process contract (docs/bridge-api.md, ``hub.bridge.edge_environment``):

- It waits for the edge's one stdout line, ``HUB_EDGE_READY {"grpc":…,"http":…,
  "discovery":…}``, for ``[edge] ready_timeout_s``; an edge that does not print it in time
  is stopped and counts as failed. Other stdout lines are logged and otherwise ignored.
- The edge's stderr goes into ``logging.getLogger("hub.edge")``. JSON records
  (``HUB_EDGE_LOG=json``) and slog text records (``text``) keep their level, message and
  attributes; any other line (a Go panic, say) is logged as it is.
- An edge that exits on its own is restarted after ``restart_initial_s``, doubling up to
  ``restart_max_s``; a run that stayed ready for ``healthy_after_s`` (a minute) starts the
  backoff over.
- It gives up, loudly, when restarting cannot help: exit code 2 (the edge rejected its
  environment) or exit code 1 several times in a row within seconds of starting (another
  EAAS server such as Engine DJ or eaas-probe holding the ports, a wrong bind address).
  A Go panic also exits with 2; it is told apart by the panic on stderr and restarted.
- ``stop()`` is graceful: close the edge's stdin (it stops at EOF), then after a moment
  send Ctrl-Break (Windows; the edge runs in its own process group, the only way to signal
  it there) or SIGTERM (POSIX; its own session, so a terminal's Ctrl-C reaches only the hub,
  which stops the edge in order), and kill it once ``stop_timeout_s`` has passed.

If the hub dies without stopping it, the edge's stdin pipe closes and it stops by itself.

Before starting it, ``hub run`` rebuilds the repo-local binary (``<repo>/edge/hub-edge``)
when a Go source of it is newer (``refresh_edge_binary``, ``[edge] auto_build``).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Literal

from hub.config import EdgeConfig

REPO_ROOT = Path(__file__).resolve().parent.parent
EDGE_LOGGER = "hub.edge"
READY_PREFIX = "HUB_EDGE_READY"
PORT_NAMES = ("grpc", "http", "discovery")
LINE_LIMIT = 1024 * 1024  # longest stdout/stderr line read in one piece
EXIT_BAD_ENVIRONMENT = 2
EXIT_FATAL = 1
EDGE_BUILD_TIMEOUT_S = 300.0  # hub run's go build of a stale edge

Command = str | os.PathLike[str] | Sequence[str | os.PathLike[str]]

_READY_RE = re.compile(r"^HUB_EDGE_READY\s+(\{.*\})\s*$")
_MAX_ERROR_CHARS = 300
_PANIC_PREFIXES = ("panic:", "fatal error:")
# slog's level names and their numeric values (DEBUG -4, INFO 0, WARN 4, ERROR 8).
_SLOG_LEVELS = {"DEBUG": -4, "INFO": 0, "WARN": 4, "WARNING": 4, "ERROR": 8}
_SLOG_LEVEL_RE = re.compile(r"^([A-Za-z]+)([+-]\d+)?$")
_LOGFMT_RE = re.compile(r'([^\s="]+)=("(?:[^"\\]|\\.)*"|[^\s"]*)')
# Names an edge attribute cannot keep as a LogRecord extra (or that the formatters use).
_RESERVED_FIELDS = frozenset(vars(logging.makeLogRecord({}))) | {
    "message",
    "asctime",
    "taskName",
    "ts",
    "level",
    "logger",
    "msg",
    "exc",
    "stack",
}


class EdgeError(RuntimeError):
    """hub-edge cannot be started at all."""


class EdgeNotFound(EdgeError):
    """No usable hub-edge binary where it was looked for."""


class EdgeStartError(EdgeError):
    """The hub-edge command could not be executed."""


def _on_windows() -> bool:
    return sys.platform == "win32"


# --------------------------------------------------------------------------------------
# Finding the binary
# --------------------------------------------------------------------------------------


def binary_name() -> str:
    return "hub-edge.exe" if _on_windows() else "hub-edge"


def build_hint(repo_root: Path = REPO_ROOT) -> str:
    return (
        f"Build it with: cd {repo_root / 'edge'} && go build -o {binary_name()} ./cmd/hub-edge"
        " (Go 1.26 or newer; on Linux and the Raspberry Pi the output is hub-edge), or point"
        " [edge] binary at it, or set [edge] enabled = false to run the core without it."
    )


def candidate_paths(repo_root: Path = REPO_ROOT) -> list[Path]:
    """Where the binary is looked for before PATH, in order."""
    name = binary_name()
    return [repo_root / "edge" / name, repo_root / "bin" / name]


def _executable(path: Path) -> bool:
    return _on_windows() or os.access(path, os.X_OK)


def locate_edge_binary(
    explicit: str | os.PathLike[str] | None = None, *, repo_root: Path | None = None
) -> Path:
    """``explicit`` when it is a runnable file; else the first runnable one of
    ``candidate_paths()``, then ``hub-edge`` on PATH. Raises ``EdgeNotFound`` with build
    instructions."""
    root = REPO_ROOT if repo_root is None else repo_root
    if explicit is not None:
        path = Path(explicit).expanduser()
        if not path.is_file():
            raise EdgeNotFound(f"hub-edge not found at {path} ([edge] binary). {build_hint(root)}")
        if not _executable(path):
            raise EdgeNotFound(f"{path} is not executable: chmod +x it ([edge] binary)")
        return path
    not_executable: list[Path] = []
    for path in candidate_paths(root):
        if path.is_file():
            if _executable(path):
                return path
            not_executable.append(path)
    found = shutil.which("hub-edge")
    if found:
        return Path(found)
    if not_executable:
        names = ", ".join(str(p) for p in not_executable)
        raise EdgeNotFound(f"{names} is not executable: chmod +x it")
    looked = ", ".join(str(p) for p in candidate_paths(root))
    raise EdgeNotFound(f"hub-edge not found (looked at {looked} and on PATH). {build_hint(root)}")


def resolve_command(command: Command | None, *, repo_root: Path | None = None) -> list[str]:
    """The argv to run: a located binary for None or a path, an argv list as given."""
    if command is None:
        return [str(locate_edge_binary(repo_root=repo_root))]
    if isinstance(command, str | os.PathLike):
        return [str(locate_edge_binary(command, repo_root=repo_root))]
    argv = [os.fspath(part) for part in command]
    if not argv:
        raise ValueError("the hub-edge command is empty")
    return argv


# --------------------------------------------------------------------------------------
# Rebuilding the repo-local binary
# --------------------------------------------------------------------------------------


def repo_edge_binary(repo_root: Path = REPO_ROOT) -> Path:
    """The repo-local build, ``<repo>/edge/hub-edge[.exe]``: the one ``hub run`` rebuilds."""
    return repo_root / "edge" / binary_name()


def replaced_module_dirs(edge_dir: Path) -> list[Path]:
    """The local directories of ``edge/go.mod``'s replace directives (``replace a => ../b``,
    one line or a block), resolved relative to ``edge_dir``. Module-version targets are
    not directories and are left out."""
    try:
        text = (edge_dir / "go.mod").read_text(encoding="utf-8")
    except OSError:
        return []
    dirs: list[Path] = []
    in_block = False
    for raw in text.splitlines():
        line = raw.split("//", 1)[0].strip()
        if in_block:
            if line == ")":
                in_block = False
                continue
        elif line.startswith("replace"):
            line = line.removeprefix("replace").strip()
            if line == "(":
                in_block = True
                continue
        else:
            continue
        if "=>" not in line:
            continue
        target = line.split("=>", 1)[1].split()
        if len(target) == 1 and (target[0].startswith((".", "/")) or Path(target[0]).is_absolute()):
            dirs.append((edge_dir / target[0]).resolve())
    return dirs


def edge_source_files(repo_root: Path = REPO_ROOT) -> Iterator[Path]:
    """Every ``*.go``, ``go.mod`` and ``go.sum`` under ``<repo>/edge`` and the replaced
    module directories (hidden directories such as ``.git`` are skipped)."""
    edge_dir = repo_root / "edge"
    if not edge_dir.is_dir():
        return
    for top in (edge_dir, *replaced_module_dirs(edge_dir)):
        for folder, subdirs, files in os.walk(top):
            subdirs[:] = [d for d in subdirs if not d.startswith(".")]
            for name in files:
                if name.endswith(".go") or name in ("go.mod", "go.sum"):
                    yield Path(folder) / name


def newer_edge_source(binary: Path, *, repo_root: Path | None = None) -> Path | None:
    """A Go source (``edge_source_files``) newer than ``binary``, or None when the binary is
    up to date (or there are no sources, as in the Docker image). Blocking."""
    try:
        built = binary.stat().st_mtime
    except OSError:
        return None
    for path in edge_source_files(REPO_ROOT if repo_root is None else repo_root):
        try:
            if path.stat().st_mtime > built:
                return path
        except OSError:
            continue
    return None


_LOCKED_RE = re.compile(
    r"being used by another process|access is denied|cannot access the file", re.IGNORECASE
)


def _go_build(
    go: Sequence[str], output: Path, edge_dir: Path, timeout_s: float
) -> tuple[bool, str]:
    env = {k: v for k, v in os.environ.items() if k.upper() not in ("GOOS", "GOARCH")}
    env["CGO_ENABLED"] = "0"  # a static binary, as scripts/build-edge.* build it
    try:
        result = subprocess.run(
            [*go, "build", "-o", str(output), "./cmd/hub-edge"],
            cwd=edge_dir,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env=env,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"go build did not finish within {timeout_s:g} s"
    except OSError as exc:
        return False, f"go could not be run: {exc}"
    if result.returncode != 0:
        output_text = (result.stderr or result.stdout).decode("utf-8", "replace").strip()
        return False, f"go build exited with code {result.returncode}: {_clip(output_text)}"
    return True, "built"


def _replace_binary(new: Path, binary: Path) -> None:
    try:
        os.replace(new, binary)
    except PermissionError:
        # A running .exe cannot be overwritten or deleted on Windows, but it can be renamed.
        aside = binary.with_name(binary.name + ".old")
        with contextlib.suppress(OSError):
            aside.unlink()
        os.replace(binary, aside)
        os.replace(new, binary)
        with contextlib.suppress(OSError):
            aside.unlink()


def build_edge_binary(
    binary: Path,
    *,
    go: Sequence[str],
    repo_root: Path | None = None,
    timeout_s: float = EDGE_BUILD_TIMEOUT_S,
) -> tuple[bool, str]:
    """``go build -o <binary> ./cmd/hub-edge`` in ``<repo>/edge``. On Windows, when the
    binary is in use, it builds to a temporary name and swaps the file. Returns
    ``(ok, detail)``; never raises. Blocking."""
    edge_dir = (REPO_ROOT if repo_root is None else repo_root) / "edge"
    ok, detail = _go_build(go, binary, edge_dir, timeout_s)
    if ok or not (_on_windows() and _LOCKED_RE.search(detail)):
        return ok, detail
    temp = binary.with_name(f"{binary.stem}.new{binary.suffix}")
    ok, detail = _go_build(go, temp, edge_dir, timeout_s)
    if not ok:
        with contextlib.suppress(OSError):
            temp.unlink()
        return ok, detail
    try:
        _replace_binary(temp, binary)
    except OSError as exc:
        with contextlib.suppress(OSError):
            temp.unlink()
        return False, f"built {temp.name} but could not replace {binary.name} (in use): {exc}"
    return True, "built (the old binary was in use, so it was swapped)"


def find_go() -> list[str] | None:
    """The go command on PATH, as an argv prefix."""
    found = shutil.which("go")
    return None if found is None else [found]


def edge_staleness(
    binary: Path, *, auto_build: bool = True, repo_root: Path | None = None
) -> tuple[Path | None, bool]:
    """``(newer source or None, whether hub run rebuilds it)`` for ``binary``. Blocking."""
    root = REPO_ROOT if repo_root is None else repo_root
    source = newer_edge_source(binary, repo_root=root)
    rebuilds = (
        source is not None
        and auto_build
        and _same_file(binary, repo_edge_binary(root))
        and find_go() is not None
    )
    return source, rebuilds


def _same_file(a: Path, b: Path) -> bool:
    try:
        return a.resolve() == b.resolve()
    except OSError:
        return False


def _shown(path: Path, root: Path) -> str:
    for base in (root, root.parent):
        with contextlib.suppress(ValueError):
            return path.relative_to(base).as_posix()
    return str(path)


def refresh_edge_binary(
    binary: Path,
    *,
    repo_root: Path | None = None,
    go: Sequence[str] | None = None,
    timeout_s: float = EDGE_BUILD_TIMEOUT_S,
    log: logging.Logger | None = None,
) -> bool:
    """Rebuild the repo-local hub-edge when a Go source of it (``newer_edge_source``) is
    newer. Never raises: without Go, after a failed build, or for any other binary (an
    explicit ``[edge] binary``, a Docker or Pi install) it logs a warning when the binary
    is stale, and the existing one is started. ``go`` is the go command (None: from
    PATH). True when it rebuilt. Blocking: call it off the event loop."""
    log = log or logging.getLogger(__name__)
    root = (REPO_ROOT if repo_root is None else repo_root).resolve()
    source = newer_edge_source(binary, repo_root=root)
    if source is None:
        return False
    changed = _shown(source, root)
    if not _same_file(binary, repo_edge_binary(root)):
        log.warning(
            "hub-edge %s is older than %s, but it is not the repo-local build (%s), so it is"
            " not rebuilt: starting it as it is",
            binary,
            changed,
            _shown(repo_edge_binary(root), root),
        )
        return False
    go = find_go() if go is None else list(go)
    if not go:
        log.warning(
            "hub-edge is older than %s, but Go is not on PATH: starting the existing binary",
            changed,
        )
        return False
    log.info(
        "hub-edge is older than %s: rebuilding it (go build -o %s ./cmd/hub-edge in %s)",
        changed,
        binary.name,
        root / "edge",
    )
    started = time.monotonic()
    ok, detail = build_edge_binary(binary, go=go, repo_root=root, timeout_s=timeout_s)
    if not ok:
        log.warning("rebuilding hub-edge failed (%s): starting the existing binary", detail)
        return False
    # go build leaves an up-to-date output untouched, and a source may carry a future
    # mtime (copied from another machine): stamp the binary as newer than all of them.
    stamp = time.time()
    for path in edge_source_files(root):
        with contextlib.suppress(OSError):
            stamp = max(stamp, path.stat().st_mtime)
    with contextlib.suppress(OSError):
        os.utime(binary, (stamp, stamp))
    log.info("hub-edge rebuilt in %.1f s: %s", time.monotonic() - started, detail)
    return True


def spawn_options() -> dict[str, Any]:
    """Process creation flags that make a graceful stop possible."""
    if _on_windows():
        # Its own process group: Ctrl-Break can then be sent to the edge alone.
        return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200)}
    # Its own session: a terminal's Ctrl-C reaches the hub only, which stops the edge.
    return {"start_new_session": True}


def stop_signal() -> int:
    """What ``stop()`` sends after stdin EOF: Ctrl-Break on Windows, else SIGTERM."""
    if _on_windows():
        return int(getattr(signal, "CTRL_BREAK_EVENT", 1))
    return int(signal.SIGTERM)


def probe_edge_binary(
    command: Command, *, timeout_s: float = 10.0, environ: Mapping[str, str] | None = None
) -> tuple[bool, str]:
    """Check that hub-edge runs, without serving anything: started without the bridge
    settings, a working edge rejects its environment at once (exit code 2) before it binds
    a port. Returns ``(ok, detail)``. Blocking; for ``hub check-config``."""
    argv = resolve_command(command)
    source = os.environ if environ is None else environ
    # No HUB_* variable may leak in: with a bridge URL and token the edge would serve.
    env = {k: v for k, v in source.items() if not k.upper().startswith("HUB_")}
    env["HUB_EDGE_LOG"] = "json"
    try:
        result = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env=env,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"did not exit within {timeout_s:g} s when started without a bridge"
    except OSError as exc:
        return False, f"cannot be run: {exc}"
    stderr = result.stderr.decode("utf-8", "replace")
    if result.returncode == EXIT_BAD_ENVIRONMENT and "HUB_BRIDGE_URL" in stderr:
        return True, "runs (it rejected an empty environment, as expected)"
    first = next((line.strip() for line in stderr.splitlines() if line.strip()), "")
    detail = f"exited with code {result.returncode} instead of rejecting an empty environment"
    return False, f"{detail}: {first[:200]}" if first else detail


# --------------------------------------------------------------------------------------
# Parsing the edge's output
# --------------------------------------------------------------------------------------


def parse_ready(line: str) -> dict[str, int] | None:
    """The ports of a ``HUB_EDGE_READY`` line, or None when it is not a valid one."""
    match = _READY_RE.match(line.strip())
    if match is None:
        return None
    try:
        data = json.loads(match.group(1))
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    ports: dict[str, int] = {}
    for name in PORT_NAMES:
        value = data.get(name)
        if isinstance(value, bool) or not isinstance(value, int):
            return None
        # Bound ports; only discovery may be -1 (off, or its port could not be bound).
        if not (1 <= value <= 65535 or (name == "discovery" and value == -1)):
            return None
        ports[name] = value
    return ports


@dataclass(frozen=True)
class EdgeLogLine:
    """One stderr line of the edge, as a log record."""

    level: int
    msg: str
    fields: dict[str, Any] = field(default_factory=dict)
    structured: bool = False  # a slog record (JSON or text), not a raw line


def slog_level(value: object) -> int:
    """A Go slog level ("INFO", "WARN", "ERROR+2", or the number) as a ``logging`` level."""
    if isinstance(value, int) and not isinstance(value, bool):
        number = value
    elif isinstance(value, str):
        match = _SLOG_LEVEL_RE.match(value.strip())
        if match is None or match.group(1).upper() not in _SLOG_LEVELS:
            return logging.INFO
        number = _SLOG_LEVELS[match.group(1).upper()] + int(match.group(2) or 0)
    else:
        return logging.INFO
    # slog levels are 4 apart, logging's 10 apart; INFO is 0 in one and 20 in the other.
    return max(logging.DEBUG, min(logging.CRITICAL, round(logging.INFO + number * 2.5)))


def _field_name(key: str) -> str:
    key = key.strip() or "field"
    return f"edge_{key}" if key in _RESERVED_FIELDS or key.startswith("_") else key


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] == '"':
        try:
            decoded = json.loads(value)  # Go's strconv.Quote is JSON for common escapes
        except ValueError:
            return value[1:-1].replace('\\"', '"').replace("\\\\", "\\")
        return decoded if isinstance(decoded, str) else value
    return value


def _parse_logfmt(text: str) -> dict[str, str] | None:
    """A slog TextHandler line (``time=… level=INFO msg="…" key=value``) as a dict, or
    None when the line is not one."""
    pairs = _LOGFMT_RE.findall(text)
    # slog separates pairs with one space; anything else on the line means it is not slog.
    if not pairs or " ".join(f"{k}={v}" for k, v in pairs) != text:
        return None
    data = {k: _unquote(v) for k, v in pairs}
    if "level" not in data or "msg" not in data:
        return None
    return data


def parse_edge_line(line: str) -> EdgeLogLine:
    """A stderr line of the edge as a log record: slog JSON, slog text, or a raw line (a
    Go panic is an error)."""
    text = line.strip()
    data: dict[str, Any] | None = None
    if text.startswith("{"):
        try:
            loaded = json.loads(text)
        except ValueError:
            loaded = None
        if isinstance(loaded, dict) and ("msg" in loaded or "level" in loaded):
            data = loaded
    if data is None and "=" in text:
        data = _parse_logfmt(text)
    if data is not None:
        fields = {
            _field_name(str(k)): v for k, v in data.items() if k not in ("time", "level", "msg")
        }
        return EdgeLogLine(slog_level(data.get("level")), str(data.get("msg", "")), fields, True)
    level = logging.ERROR if text.startswith(_PANIC_PREFIXES) else logging.WARNING
    return EdgeLogLine(level, text)


def _clip(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= _MAX_ERROR_CHARS else text[: _MAX_ERROR_CHARS - 1] + "…"


async def _lines(stream: asyncio.StreamReader | None, log: logging.Logger) -> AsyncIterator[str]:
    if stream is None:
        return
    while True:
        try:
            raw = await stream.readline()
        except ValueError:  # longer than LINE_LIMIT: the reader dropped what it had
            log.warning(
                "hub-edge wrote a line longer than %d bytes; part of it was dropped", LINE_LIMIT
            )
            continue
        except OSError:  # the pipe broke along with the process
            return
        if not raw:
            return
        yield raw.decode("utf-8", "replace").rstrip("\r\n")


async def _finished(task: asyncio.Future[Any], timeout: float) -> bool:
    if task.done():
        return True
    if timeout <= 0:
        return False
    done, _ = await asyncio.wait({task}, timeout=timeout)
    return bool(done)


# --------------------------------------------------------------------------------------
# The supervisor
# --------------------------------------------------------------------------------------

Verdict = Literal["bad-environment", "fast-failure", "crash"]


@dataclass
class EdgeRun:
    """How one run of the edge went (loop times)."""

    pid: int | None
    started: float
    ended: float = 0.0
    ready_at: float | None = None
    returncode: int | None = None
    spawn_error: OSError | None = None
    timed_out: bool = False  # no READY line in time; stopped by the supervisor
    panicked: bool = False
    last_error: str | None = None  # the last error the edge logged


class EdgeProcess:
    """One supervised hub-edge: ``await start()``, then ``await stop()``.

    ``command`` is the binary (None: ``locate_edge_binary()``; a path: that binary) or an
    argv list, which tests use to run a fake edge with the Python interpreter. ``env`` is
    the child's whole environment (None: the hub's own).
    """

    # Tunables; class attributes so tests can shorten them.
    signal_after_s: ClassVar[float] = 2.0  # stop(): stdin EOF first, the signal after this
    fast_exit_s: ClassVar[float] = 10.0  # an exit 1 this soon after starting: a misstart
    max_fast_failures: ClassVar[int] = 3  # this many misstarts in a row end the restarts
    healthy_after_s: ClassVar[float] = 60.0  # ready this long: the backoff starts over
    kill_wait_s: ClassVar[float] = 5.0
    drain_timeout_s: ClassVar[float] = 2.0  # output still in the pipes after an exit

    def __init__(
        self,
        command: Command | None = None,
        *,
        env: Mapping[str, str] | None = None,
        config: EdgeConfig | None = None,
        log: logging.Logger | None = None,
        edge_log: logging.Logger | None = None,
        repo_root: Path | None = None,
    ) -> None:
        self._command = command
        self._repo_root = repo_root
        self._env = dict(env) if env is not None else None
        self._config = config or EdgeConfig()
        self._log = log or logging.getLogger(__name__)
        self._edge_log = edge_log or logging.getLogger(EDGE_LOGGER)
        self._argv: list[str] | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._ports: dict[str, int] | None = None
        self._restarts = 0
        self._returncode: int | None = None
        self._gave_up = False
        self._failure: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._first: asyncio.Future[dict[str, int] | None] | None = None
        self._stop = asyncio.Event()
        self._ready = asyncio.Event()

    # -- state ---------------------------------------------------------------------------

    @property
    def argv(self) -> list[str] | None:
        return None if self._argv is None else list(self._argv)

    @property
    def pid(self) -> int | None:
        """The running edge's process id."""
        proc = self._proc
        return proc.pid if proc is not None and proc.returncode is None else None

    @property
    def running(self) -> bool:
        return self.pid is not None

    @property
    def ports(self) -> dict[str, int] | None:
        """``{"grpc", "http", "discovery"}`` from the running edge's READY line."""
        return None if self._ports is None else dict(self._ports)

    @property
    def restarts(self) -> int:
        return self._restarts

    @property
    def returncode(self) -> int | None:
        """The exit code of the last run that ended."""
        return self._returncode

    @property
    def gave_up(self) -> bool:
        return self._gave_up

    @property
    def failure(self) -> str | None:
        """Why the supervisor gave up, when it did."""
        return self._failure

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> dict[str, int] | None:
        """Start the edge and wait for the first run's READY line: its ports, or None when
        that run failed (the supervisor then restarts it, or gives up). Raises
        ``EdgeNotFound`` without a binary and ``EdgeStartError`` when it cannot be run."""
        if self._task is not None:
            raise RuntimeError("EdgeProcess.start() was already called")
        argv = resolve_command(self._command, repo_root=self._repo_root)
        self._argv = argv
        loop = asyncio.get_running_loop()
        first: asyncio.Future[dict[str, int] | None] = loop.create_future()
        first.add_done_callback(_retrieve)
        self._first = first
        self._log.info("starting hub-edge: %s", " ".join(argv))
        self._task = loop.create_task(self._supervise(argv), name="hub-edge supervisor")
        return await asyncio.shield(first)

    async def wait_ready(self, timeout: float | None = None) -> dict[str, int] | None:
        """The ports once the edge is ready (now, or after a restart); None when it is not
        within ``timeout``, or when supervision has ended."""
        if self._ready.is_set():
            return self.ports
        task = self._task
        if task is None or task.done():
            return None
        waiter = asyncio.ensure_future(self._ready.wait())
        try:
            await asyncio.wait({waiter, task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            waiter.cancel()
        return self.ports if self._ready.is_set() else None

    async def stop(self) -> None:
        """Stop the edge gracefully (see the module docstring) and end supervision."""
        self._stop.set()
        task = self._task
        if task is None or task.done():
            return
        limit = self._config.stop_timeout_s + self.kill_wait_s + self.drain_timeout_s + 5.0
        done, _ = await asyncio.wait({task}, timeout=limit)
        if not done:
            self._log.error("the hub-edge supervisor did not stop within %g s", limit)
            task.cancel()
            await asyncio.wait({task}, timeout=self.kill_wait_s)

    # -- supervision ---------------------------------------------------------------------

    async def _supervise(self, argv: list[str]) -> None:
        cfg = self._config
        delay = cfg.restart_initial_s
        fast_failures = 0
        first = True
        try:
            while not self._stop.is_set():
                run = await self._run_once(argv)  # resolves start() when it gets ready
                if first:
                    first = False
                    if run.spawn_error is not None:
                        error = EdgeStartError(f"could not run {argv[0]}: {run.spawn_error}")
                        self._gave_up, self._failure = True, str(error)
                        if self._first is not None and not self._first.done():
                            self._first.set_exception(error)
                        return
                    if self._first is not None and not self._first.done():
                        self._first.set_result(None)  # it never got ready
                if self._stop.is_set():
                    return
                if run.ready_at is not None and run.ended - run.ready_at >= self.healthy_after_s:
                    delay = cfg.restart_initial_s
                    fast_failures = 0
                verdict = self._verdict(run)
                if verdict == "bad-environment":
                    self._give_up(
                        "hub-edge rejected its environment (exit code 2"
                        f"{_detail(run.last_error)}). That is a configuration problem, not a"
                        " crash: the edge's message names the setting ([server] or [edge])"
                    )
                    return
                if verdict == "fast-failure":
                    fast_failures += 1
                    if fast_failures >= self.max_fast_failures:
                        self._give_up(
                            f"hub-edge failed {fast_failures} times in a row while starting"
                            f" (exit code 1{_detail(run.last_error)}). That is a"
                            " misconfiguration, not a crash: usually another EAAS server"
                            " already holds TCP 50010/50020 on this computer (Engine DJ, or"
                            " the eaas-probe tool) or [server] bind_ip is not an address of"
                            " this computer"
                        )
                        return
                else:
                    fast_failures = 0
                self._log.warning("%s; restarting it in %g s", _describe(run, cfg), delay)
                if not await self._sleep(delay):
                    return
                delay = min(delay * 2, cfg.restart_max_s)
                self._restarts += 1
        except Exception:
            self._log.exception("the hub-edge supervisor failed; hub-edge is not supervised")
            self._gave_up, self._failure = True, "the supervisor failed"
        finally:
            if self._first is not None and not self._first.done():
                self._first.set_result(None)

    def _verdict(self, run: EdgeRun) -> Verdict:
        if run.spawn_error is not None or run.timed_out:
            return "crash"
        if run.returncode == EXIT_BAD_ENVIRONMENT and not run.panicked:
            return "bad-environment"
        if run.returncode == EXIT_FATAL and (
            run.ready_at is None or run.ended - run.started < self.fast_exit_s
        ):
            return "fast-failure"
        return "crash"

    def _give_up(self, reason: str) -> None:
        self._gave_up, self._failure = True, reason
        self._log.critical("%s. hub-edge is not restarted; players cannot see the hub", reason)

    async def _sleep(self, delay: float) -> bool:
        """Wait ``delay`` seconds; False when ``stop()`` was called meanwhile."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(delay):
                await self._stop.wait()
        return not self._stop.is_set()

    async def _run_once(self, argv: list[str]) -> EdgeRun:
        loop = asyncio.get_running_loop()
        run = EdgeRun(pid=None, started=loop.time())
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self._env,
                limit=LINE_LIMIT,
                **spawn_options(),
            )
        except OSError as exc:
            run.spawn_error, run.ended = exc, loop.time()
            if self._restarts or self._returncode is not None:
                self._log.error("hub-edge could not be started again: %s", exc)
            return run
        self._proc = proc
        run.pid = proc.pid
        self._log.info("hub-edge started (pid %d)", proc.pid)
        ready: asyncio.Future[dict[str, int]] = loop.create_future()
        readers = [
            loop.create_task(self._read_stdout(proc, ready), name=f"hub-edge {proc.pid} stdout"),
            loop.create_task(self._read_stderr(proc, run), name=f"hub-edge {proc.pid} stderr"),
        ]
        exited = loop.create_task(proc.wait(), name=f"hub-edge {proc.pid} exit")
        stopping: asyncio.Future[Any] = loop.create_task(
            self._stop.wait(), name="hub-edge stop request"
        )
        try:
            waiters: set[asyncio.Future[Any]] = {ready, exited, stopping}
            await asyncio.wait(
                waiters, timeout=self._config.ready_timeout_s, return_when=asyncio.FIRST_COMPLETED
            )
            if ready.done():
                run.ready_at = loop.time()
                ports = self._ports = ready.result()
                self._ready.set()
                self._log.info(
                    "hub-edge ready (pid %d): gRPC port %d, HTTP port %d, discovery %s",
                    proc.pid,
                    ports["grpc"],
                    ports["http"],
                    "off" if ports["discovery"] < 0 else f"port {ports['discovery']}",
                )
                if self._first is not None and not self._first.done():
                    self._first.set_result(dict(ports))
                await asyncio.wait({exited, stopping}, return_when=asyncio.FIRST_COMPLETED)
            elif not exited.done() and not stopping.done():
                run.timed_out = True
                self._log.error(
                    "hub-edge (pid %d) printed no %s line within %g s; stopping it",
                    proc.pid,
                    READY_PREFIX,
                    self._config.ready_timeout_s,
                )
            if not exited.done():
                await self._terminate(proc, exited)
        finally:
            stopping.cancel()
            if not exited.done():  # cancelled: never leave the edge behind
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()
            await asyncio.wait(readers, timeout=self.drain_timeout_s)
            for task in readers:
                task.cancel()
            if not ready.done():
                ready.cancel()
            self._ready.clear()
            self._ports = None
            self._proc = None
            run.ended = loop.time()
            run.returncode = proc.returncode
            self._returncode = proc.returncode
        return run

    async def _terminate(self, proc: asyncio.subprocess.Process, exited: asyncio.Task[int]) -> None:
        """stdin EOF, then the stop signal, then kill (see the module docstring)."""
        loop = asyncio.get_running_loop()
        timeout = self._config.stop_timeout_s
        deadline = loop.time() + timeout
        if proc.stdin is not None:
            with contextlib.suppress(Exception):
                proc.stdin.close()
        if await _finished(exited, min(self.signal_after_s, timeout)):
            return
        sig = stop_signal()
        try:
            proc.send_signal(sig)
        except ProcessLookupError:
            pass
        except (OSError, ValueError) as exc:
            # No console to send Ctrl-Break through, for one; the kill below still comes.
            self._log.info("could not signal hub-edge (pid %d): %s", proc.pid, exc)
        else:
            self._log.debug("sent hub-edge (pid %d) signal %d", proc.pid, sig)
        if await _finished(exited, deadline - loop.time()):
            return
        self._log.warning(
            "hub-edge (pid %d) did not stop within %g s; killing it", proc.pid, timeout
        )
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.kill()
        if not await _finished(exited, self.kill_wait_s):
            self._log.error("hub-edge (pid %d) did not exit after being killed", proc.pid)

    # -- output --------------------------------------------------------------------------

    async def _read_stdout(
        self, proc: asyncio.subprocess.Process, ready: asyncio.Future[dict[str, int]]
    ) -> None:
        async for line in _lines(proc.stdout, self._log):
            if line.startswith(READY_PREFIX):
                ports = parse_ready(line)
                if ports is None:
                    self._edge_log.error("hub-edge printed a malformed ready line: %s", line[:200])
                elif ready.done():
                    self._edge_log.warning("hub-edge printed a second ready line; ignored")
                else:
                    ready.set_result(ports)
            elif line.strip():
                self._edge_log.info("stdout: %s", line)

    async def _read_stderr(self, proc: asyncio.subprocess.Process, run: EdgeRun) -> None:
        async for line in _lines(proc.stderr, self._log):
            if line.strip():
                self._forward(line, run)

    def _forward(self, line: str, run: EdgeRun) -> None:
        entry = parse_edge_line(line)
        level = entry.level
        if not entry.structured:
            if line.lstrip().startswith(_PANIC_PREFIXES):
                if not run.panicked:
                    run.last_error = _clip(line)
                run.panicked = True
            elif run.panicked:
                level = logging.ERROR  # the goroutine dump that follows a panic
        elif level >= logging.ERROR:
            err = entry.fields.get("err")
            run.last_error = _clip(f"{entry.msg}: {err}" if err else entry.msg)
        self._edge_log.log(level, "%s", entry.msg, extra=entry.fields)


def _retrieve(future: asyncio.Future[Any]) -> None:
    # Nobody may be awaiting start() any more (its caller was cancelled).
    if not future.cancelled():
        future.exception()


def _detail(error: str | None) -> str:
    return f": {error}" if error else ""


def _describe(run: EdgeRun, cfg: EdgeConfig) -> str:
    if run.spawn_error is not None:
        return f"hub-edge could not be started ({run.spawn_error})"
    if run.timed_out:
        return f"hub-edge (pid {run.pid}) was stopped: no {READY_PREFIX} line in {cfg.ready_timeout_s:g} s"
    ran = run.ended - run.started
    return f"hub-edge (pid {run.pid}) exited with code {run.returncode} after {ran:.1f} s{_detail(run.last_error)}"
