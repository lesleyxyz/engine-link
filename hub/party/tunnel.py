"""The supervised cloudflared process that puts the party's guest page on the internet
(docs/party.md, ``[party.tunnel]``).

cloudflared keeps a few outgoing connections to Cloudflare (port 7844: TCP with the default
``protocol = "http2"``, UDP with ``quic``; a quick tunnel also asks api.trycloudflare.com
for its address over HTTPS) and forwards the guests' requests to the guest server's
``origin_url`` (``http://127.0.0.1:<guest_port>``, never the DJ server). Nothing listens on
the venue's network.

- ``quick``: ``cloudflared tunnel --config <file> --no-autoupdate [--protocol P] --url
  <origin>``. No
  account; Cloudflare hands out a new ``https://<words>.trycloudflare.com`` address at every
  start, which is read from cloudflared's output (the first such address on a line that is
  not an error; ``api.trycloudflare.com``, which it posts to, is not one).
- ``named``: ``cloudflared tunnel --config <file> --no-autoupdate [--protocol P] run``, the
  tunnel of the
  user's Cloudflare account; its token goes to the child in ``TUNNEL_TOKEN`` (never in
  argv, never logged; it is registered with ``hub.logs`` so even cloudflared echoing it
  is masked). The address is fixed, ``https://<[party.tunnel] hostname>``. Without a token
  or a hostname the tunnel is in the ``error`` state and nothing runs.
- ``off``: nothing runs; the state stays ``off``.

The child's environment is the hub's (or ``env``) without what cloudflared has no business
seeing: the hub's own ``HUB_*`` settings, every variable of the hub's secret namespaces and
any variable whose name says it holds a secret, and ``TUNNEL_*`` (cloudflared reads its
options from those: a stray ``TUNNEL_URL`` would change what it publishes). The protocol is
also set as ``TUNNEL_TRANSPORT_PROTOCOL``, the flag's own variable: should ``tunnel run``
read a ``--protocol`` of its own rather than the ``tunnel`` command's, the environment
still reaches it.

For the same reason cloudflared always gets ``--config`` with a file the hub writes before
every start (``CONFIG_TEXT``: no ingress rules, nothing else that matters). Without it,
cloudflared reads the user's own ``~/.cloudflared/config.yml``, whose ingress rules win over
``--url`` and whose ``loglevel``, ``logfile`` or ``metrics`` would apply to the party's tunnel.
The file is ``config_file`` (the hub passes ``<data dir>/party/cloudflared.yml``) or, without
one, a file in a temporary directory of the tunnel's own, removed by ``stop()``.

Supervision, like ``hub/edge_process.py``'s: the process is spawned in its own process
group (Windows, also without a console window) or session (POSIX), so a Ctrl-C in the hub's
terminal reaches the hub only, which stops it in order. On Windows it is also put in a Job
Object that kills it when its last handle closes: the tunnel holds that handle while
cloudflared runs, so when the hub dies without stopping it (the console window closed, a
second Ctrl-C, a crash, Task Manager) cloudflared dies too instead of publishing the guest
port for nobody. (If the job cannot be made, which is logged at debug, the tunnel runs
anyway.) Its stdout and stderr lines are
logged at debug, errors at warning. The status (``TunnelStatus``) moves through
``starting`` -> ``up`` (the first "Registered tunnel connection" line) -> ``down`` (it
exited), with ``error`` when cloudflared cannot be found or started, or registers no
connection within ``ready_timeout_s`` (it is then killed). Every run after a failure waits
``restart_initial_s``, doubling up to ``restart_max_s``; a run that was up for a minute
starts the backoff over. ``on_change`` gets the status whenever its state, address, error
or pid changes; an exception it raises is logged and changes nothing.

``error`` is the last error line cloudflared printed (or why it is not running), trimmed
and masked; a registered connection clears it, since cloudflared reconnects by itself.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar

from hub.config import HubConfig, PartyTunnelConfig
from hub.logs import is_sensitive_key, redact, register_secret
from hub.party.models import TunnelStatus
from hub.tools.catalog import detect_platform
from hub.tools.manager import find_on_path

NOT_FOUND = "cloudflared not found (it is downloaded at startup; or set [party.tunnel] binary)"
LINE_LIMIT = 64 * 1024  # longest output line read in one piece
REGISTERED = "Registered tunnel connection"
# The whole of the hub's cloudflared config file: no ingress (``--url`` is what is
# published), and the option the argv sets anyway, so the file is valid YAML with a key.
CONFIG_TEXT = (
    "# Written by engine-link's hub before every party tunnel start; edits are lost.\n"
    "# It keeps ~/.cloudflared/config.yml (its ingress, loglevel, metrics) out of the tunnel.\n"
    "no-autoupdate: true\n"
)

_MAX_ERROR_CHARS = 300
# Never handed to cloudflared: the hub's own settings (bridge, edge, secrets backend),
# cloudflared's own options (only argv and what this module sets count) and the namespaces
# of the hub's secrets (``hub secrets set beatport.password`` reads BEATPORT_PASSWORD).
_WITHHELD_PREFIXES = ("HUB_", "TUNNEL_", "BEATPORT_", "SPOTIFY_", "PARTY_")
# cloudflared's (zerolog's) console lines: "<time> <LVL> <message> key=value ...".
_LEVEL_PREFIX_RE = re.compile(r"^\S+\s+(?:TRC|DBG|INF|WRN|ERR|FTL|PNC)\s+")
_ERROR_LEVEL_RE = re.compile(r"\s(?:ERR|FTL|PNC)\s")
_ERROR_WORD_RE = re.compile(r"\berror\b", re.IGNORECASE)
_QUICK_URL_RE = re.compile(
    r"https://([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)\.trycloudflare\.com(?![a-z0-9.-])",
    re.IGNORECASE,
)
_HOSTNAME_RE = re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?(?::\d{1,5})?")
# Error lines that are not the tunnel's problem: a guest's phone gave up on a request.
_BENIGN = ("Incoming request ended abruptly",)


def spawn_options() -> dict[str, Any]:
    """Process creation flags: its own process group (Windows; no console window either)
    or session (POSIX), so a terminal's Ctrl-C reaches the hub only."""
    if sys.platform == "win32":
        flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200) | getattr(
            subprocess, "CREATE_NO_WINDOW", 0x08000000
        )
        return {"creationflags": flags}
    return {"start_new_session": True}


# Windows Job Objects (winnt.h).
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9  # JOBOBJECTINFOCLASS
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_PROCESS_TERMINATE = 0x0001
_PROCESS_SET_QUOTA = 0x0100


class _KillOnCloseJob:
    """A Windows Job Object holding one process, which Windows kills when the job's last
    handle closes: ``close()``, or the hub's process ending however it ends."""

    def __init__(self, handle: int) -> None:
        self._handle: int | None = handle

    @classmethod
    def assign(cls, pid: int, log: logging.Logger) -> _KillOnCloseJob | None:
        """Put process ``pid`` in a new kill-on-close job. None on other systems or when
        that fails (logged at debug: the tunnel runs without it)."""
        if sys.platform != "win32":
            return None
        import ctypes
        from ctypes import wintypes

        class BasicLimits(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class IoCounters(ctypes.Structure):
            _fields_ = [
                (name, ctypes.c_uint64)
                for name in (
                    "ReadOperationCount",
                    "WriteOperationCount",
                    "OtherOperationCount",
                    "ReadTransferCount",
                    "WriteTransferCount",
                    "OtherTransferCount",
                )
            ]

        class ExtendedLimits(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", BasicLimits),
                ("IoInfo", IoCounters),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        try:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.CreateJobObjectW.argtypes = (wintypes.LPVOID, wintypes.LPCWSTR)
            kernel32.CreateJobObjectW.restype = wintypes.HANDLE
            kernel32.SetInformationJobObject.argtypes = (
                wintypes.HANDLE,
                ctypes.c_int,
                wintypes.LPVOID,
                wintypes.DWORD,
            )
            kernel32.SetInformationJobObject.restype = wintypes.BOOL
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
            kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            kernel32.CloseHandle.restype = wintypes.BOOL

            job = kernel32.CreateJobObjectW(None, None)
            if not job:
                raise ctypes.WinError(ctypes.get_last_error())
            try:
                limits = ExtendedLimits()
                limits.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                if not kernel32.SetInformationJobObject(
                    job,
                    _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    ctypes.byref(limits),
                    ctypes.sizeof(limits),
                ):
                    raise ctypes.WinError(ctypes.get_last_error())
                # The pid is not reused meanwhile: asyncio holds the process's handle.
                process = kernel32.OpenProcess(_PROCESS_SET_QUOTA | _PROCESS_TERMINATE, False, pid)
                if not process:
                    raise ctypes.WinError(ctypes.get_last_error())
                try:
                    if not kernel32.AssignProcessToJobObject(job, process):
                        raise ctypes.WinError(ctypes.get_last_error())
                finally:
                    kernel32.CloseHandle(process)
            except BaseException:
                kernel32.CloseHandle(job)
                raise
        except Exception as exc:
            log.debug("party tunnel: no kill-on-close job for cloudflared (pid %d): %s", pid, exc)
            return None
        return cls(int(job))

    def close(self) -> None:
        """Close the job: Windows kills the process if it still runs. Idempotent."""
        handle, self._handle = self._handle, None
        if handle is None or sys.platform != "win32":
            return
        import ctypes
        from ctypes import wintypes

        close_handle = ctypes.WinDLL("kernel32").CloseHandle
        close_handle.argtypes = (wintypes.HANDLE,)
        close_handle.restype = wintypes.BOOL
        close_handle(handle)


def tunnel_argv(
    prefix: Sequence[str],
    config: PartyTunnelConfig,
    origin_url: str,
    *,
    config_file: str | os.PathLike[str] | None = None,
) -> list[str]:
    """cloudflared's argv: ``prefix`` (the binary, or an interpreter and a script in tests)
    then the ``tunnel`` command. Its options go between ``tunnel`` and ``run``: they belong
    to the ``tunnel`` command (as in the dashboard's ``tunnel --no-autoupdate run``).
    ``config_file`` (the hub's own, see the module docstring) comes first, as ``--config``."""
    argv = [*prefix, "tunnel"]
    if config_file is not None:
        argv += ["--config", os.fspath(config_file)]
    argv.append("--no-autoupdate")
    if config.protocol != "auto":
        argv += ["--protocol", config.protocol]
    if config.mode == "named":
        argv.append("run")
    else:
        argv += ["--url", origin_url]
    return argv


def _withheld(name: str) -> bool:
    return name.upper().startswith(_WITHHELD_PREFIXES) or is_sensitive_key(name)


def child_environment(
    base: Mapping[str, str], *, token: str | None = None, protocol: str = "auto"
) -> dict[str, str]:
    """cloudflared's environment: ``base`` without the variables it must not see (see the
    module docstring), plus ``TUNNEL_TRANSPORT_PROTOCOL`` and, for a named tunnel,
    ``TUNNEL_TOKEN``."""
    env = {key: value for key, value in base.items() if not _withheld(key)}
    if protocol != "auto":
        env["TUNNEL_TRANSPORT_PROTOCOL"] = protocol
    if token:
        env["TUNNEL_TOKEN"] = token
    return env


def find_cloudflared(config: HubConfig) -> list[str] | None:
    """The argv prefix that runs cloudflared: ``[party.tunnel] binary``, else ``[tools.
    cloudflared] path`` (a file, or a directory holding it), else cloudflared on PATH (the
    tool manager puts its installs first on PATH, also once a background download ends).
    None when there is none. Cheap (a few stats): the tunnel asks before every start.

    PATH is searched like ``shutil.which`` does, except that on Windows the current
    directory is never searched (``find_on_path``)."""
    host = detect_platform()
    exe = host.exe("cloudflared")
    for configured in (config.party.tunnel.binary, config.tools.tool("cloudflared").path):
        if configured is None:
            continue
        path = configured.expanduser()
        if path.is_dir():
            path = path / exe
        if path.is_file():
            return [str(path)]
    found = find_on_path(exe, host)
    return [str(found)] if found is not None else None


def _clip(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= _MAX_ERROR_CHARS else text[: _MAX_ERROR_CHARS - 1] + "…"


async def _exited(proc: asyncio.subprocess.Process, timeout: float) -> bool:
    """Whether ``proc`` exits within ``timeout`` seconds."""
    try:
        async with asyncio.timeout(timeout):
            await proc.wait()
    except TimeoutError:
        return False
    return True


@dataclass
class _Run:
    """One cloudflared process (loop times)."""

    pid: int
    started: float
    up_at: float | None = None  # its first registered connection
    url: str | None = None  # quick: the address it printed
    last_error: str | None = None
    up: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass(frozen=True)
class _Outcome:
    healthy: bool  # up long enough to start the backoff over
    why: str  # for the log: why it is not running any more


class Tunnel:
    """One supervised cloudflared: ``await start()`` (returns at once), ``await stop()``.

    ``find_binary`` gives the argv prefix that runs cloudflared (``find_cloudflared``), or
    None; it is asked again before every start, so a binary downloaded meanwhile is used.
    ``env`` is the environment cloudflared's is made from (None: the hub's own).
    ``config_file`` is where the hub's cloudflared config is written before every start
    (None: in a temporary directory of the tunnel's own, removed by ``stop()``)."""

    # Tunables; class attributes so tests can shorten them.
    healthy_after_s: ClassVar[float] = 60.0  # up this long: the backoff starts over
    kill_wait_s: ClassVar[float] = 5.0
    drain_timeout_s: ClassVar[float] = 2.0  # output still in the pipes after an exit

    def __init__(
        self,
        *,
        config: PartyTunnelConfig,
        origin_url: str,
        token: str | None,
        find_binary: Callable[[], Sequence[str] | None],
        on_change: Callable[[TunnelStatus], None],
        log: logging.Logger,
        env: Mapping[str, str] | None = None,
        config_file: Path | None = None,
    ) -> None:
        self._config = config
        self._origin_url = origin_url
        self._token = token or None
        self._find_binary = find_binary
        self._on_change = on_change
        self._log = log
        self._env = dict(env) if env is not None else None
        self._config_file = config_file
        self._temp_dir: Path | None = None  # holds the config file when config_file is None
        self._job: _KillOnCloseJob | None = None  # Windows: kills cloudflared with the hub
        self._status = TunnelStatus(mode=config.mode, state="off")
        self._task: asyncio.Task[None] | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._readers: set[asyncio.Task[None]] = set()
        self._stopping = False
        self._missing_logged = False
        # Should cloudflared ever print it, the hub's log formatters mask it.
        register_secret(self._token)

    # -- state ---------------------------------------------------------------------------

    @property
    def status(self) -> TunnelStatus:
        return self._status.model_copy()

    def _fixed_url(self) -> str | None:
        """A named tunnel's address (it does not change); quick tunnels learn theirs."""
        if self._config.mode == "named" and self._config.hostname:
            return f"https://{self._config.hostname}"
        return None

    def _problem(self) -> str | None:
        """Why this configuration cannot run at all."""
        if self._config.mode != "named":
            return None
        problems = []
        hostname = self._config.hostname
        if not hostname:
            problems.append(
                '[party.tunnel] mode = "named" needs hostname (the public hostname routed'
                " to the guest port)"
            )
        elif not _HOSTNAME_RE.fullmatch(hostname):
            problems.append(f"[party.tunnel] hostname {hostname!r} is not a hostname")
        if not self._token:
            problems.append(
                "the named tunnel needs its token: uv run --no-sync hub secrets set"
                " party.tunnel_token"
            )
        return "; ".join(problems) or None

    def _update(self, **changes: Any) -> None:
        current = self._status
        new = current.model_copy(update=changes)
        if (new.state, new.url, new.error, new.pid) == (
            current.state,
            current.url,
            current.error,
            current.pid,
        ):
            return
        if new.state != current.state:
            new.since = time.time()
        self._status = new
        try:
            self._on_change(new.model_copy())
        except Exception:  # the supervisor carries on whatever the listener does
            self._log.exception("party tunnel: the status listener failed")

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        """Start supervising cloudflared and return at once (the status follows through
        ``on_change``). A second call while it runs does nothing."""
        if self._task is not None and not self._task.done():
            return
        self._stopping = False
        self._missing_logged = False
        if self._config.mode == "off":
            self._update(state="off", url=None, error=None, pid=None)
            return
        problem = self._problem()
        if problem is not None:
            self._log.error("party tunnel: %s; it is not started", problem)
            self._update(state="error", url=None, error=problem, pid=None)
            return
        self._update(state="starting", url=self._fixed_url(), error=None, pid=None)
        self._task = asyncio.get_running_loop().create_task(
            self._supervise(), name="party tunnel supervisor"
        )

    async def stop(self) -> None:
        """End supervision and cloudflared (terminate, then kill after ``stop_timeout_s``).
        Idempotent; the state is ``off`` afterwards."""
        self._stopping = True
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task})
        proc, self._proc = self._proc, None
        if proc is not None and proc.returncode is None:
            await self._terminate(proc)
        self._release_job()
        await self._drain()
        temp_dir, self._temp_dir = self._temp_dir, None
        if temp_dir is not None:
            shutil.rmtree(temp_dir, ignore_errors=True)
        self._update(state="off", url=None, error=None, pid=None)

    def _release_job(self) -> None:
        """Close the job of the latest cloudflared (killing it, should it still run)."""
        job, self._job = self._job, None
        if job is not None:
            job.close()

    def _write_config(self) -> Path:
        """Write the hub's cloudflared config file (``CONFIG_TEXT``) and return its path."""
        path = self._config_file
        if path is None:
            if self._temp_dir is None or not self._temp_dir.is_dir():
                self._temp_dir = Path(tempfile.mkdtemp(prefix="hub-cloudflared-"))
            path = self._temp_dir / "cloudflared.yml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(CONFIG_TEXT, encoding="utf-8")
        return path

    async def _terminate(self, proc: asyncio.subprocess.Process) -> None:
        # On Windows terminate() is TerminateProcess; cloudflared has no console there for
        # a Ctrl-Break to reach. On POSIX it is SIGTERM, which cloudflared handles.
        timeout = self._config.stop_timeout_s
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.terminate()
        if await _exited(proc, timeout):
            return
        self._log.warning(
            "party tunnel: cloudflared (pid %d) did not stop within %g s; killing it",
            proc.pid,
            timeout,
        )
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.kill()
        if not await _exited(proc, self.kill_wait_s):
            self._log.error("party tunnel: cloudflared (pid %d) did not exit when killed", proc.pid)

    async def _drain(self) -> None:
        """Let the output readers finish what is still in the pipes, then end them."""
        readers = set(self._readers)
        if not readers:
            return
        _, pending = await asyncio.wait(readers, timeout=self.drain_timeout_s)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending)

    # -- supervision ---------------------------------------------------------------------

    async def _supervise(self) -> None:
        cfg = self._config
        delay = cfg.restart_initial_s
        try:
            while True:
                outcome = await self._run_once()
                if outcome.healthy:
                    delay = cfg.restart_initial_s
                # A missing binary is retried all night long: say so once, not every minute.
                missing = outcome.why == NOT_FOUND
                level = logging.DEBUG if missing and self._missing_logged else logging.WARNING
                self._missing_logged = missing
                self._log.log(level, "party tunnel: %s; trying again in %g s", outcome.why, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, cfg.restart_max_s)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._log.exception("party tunnel: the supervisor failed; the tunnel is not running")
            self._update(state="error", error="the tunnel's supervisor failed (see the hub's log)")
        finally:
            proc = self._proc
            if proc is not None and proc.returncode is None and not self._stopping:
                # Cancelled other than by stop() (the loop is closing): never leave it behind.
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()
                self._release_job()

    def _locate(self) -> list[str] | None:
        try:
            prefix = self._find_binary()
        except Exception:
            self._log.exception("party tunnel: looking for cloudflared failed")
            return None
        return list(prefix) if prefix else None

    async def _run_once(self) -> _Outcome:
        """One cloudflared process, from spawn to exit."""
        cfg = self._config
        prefix = self._locate()
        if prefix is None:
            self._update(state="error", url=self._fixed_url(), error=NOT_FOUND, pid=None)
            return _Outcome(False, NOT_FOUND)
        try:
            config_file = self._write_config()
        except OSError as exc:  # never run without it: the user's config.yml would apply
            message = _clip(f"the cloudflared config file could not be written: {exc}")
            self._update(state="error", url=self._fixed_url(), error=message, pid=None)
            return _Outcome(False, message)
        argv = tunnel_argv(prefix, cfg, self._origin_url, config_file=config_file)
        base = os.environ if self._env is None else self._env
        env = child_environment(base, token=self._token, protocol=cfg.protocol)
        self._update(state="starting", url=self._fixed_url(), pid=None)
        loop = asyncio.get_running_loop()
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
                limit=LINE_LIMIT,
                **spawn_options(),
            )
        except (OSError, ValueError) as exc:  # missing, not executable, wrong architecture
            message = _clip(redact(f"cloudflared could not be started: {exc}"))
            self._update(state="error", error=message, pid=None)
            return _Outcome(False, message)
        self._proc = proc
        self._job = _KillOnCloseJob.assign(proc.pid, self._log)
        run = _Run(pid=proc.pid, started=loop.time())
        # argv holds no secret: the token travels in the environment.
        self._log.info("party tunnel: cloudflared started (pid %d): %s", proc.pid, " ".join(argv))
        self._update(pid=proc.pid)
        for name, stream in (("stdout", proc.stdout), ("stderr", proc.stderr)):
            reader = loop.create_task(
                self._read(stream, run), name=f"cloudflared {proc.pid} {name}"
            )
            self._readers.add(reader)
            reader.add_done_callback(self._readers.discard)
        exited = loop.create_task(proc.wait(), name=f"cloudflared {proc.pid} exit")
        registered = loop.create_task(run.up.wait(), name=f"cloudflared {proc.pid} up")
        try:
            await asyncio.wait(
                {exited, registered},
                timeout=cfg.ready_timeout_s,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            registered.cancel()
        if not run.up.is_set() and not exited.done():
            # Stuck (a proxy swallowing the connection, a blocked protocol): error, kill.
            problem = f"no tunnel connection within {cfg.ready_timeout_s:g} s"
            if run.last_error:
                problem += f" (last error: {run.last_error})"
            self._update(state="error", error=_clip(problem))
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
            await asyncio.wait({exited}, timeout=self.kill_wait_s)
            self._release_job()
            await self._drain()
            self._proc = None
            self._update(url=self._fixed_url(), pid=None)
            return _Outcome(False, f"cloudflared (pid {proc.pid}) was killed: {problem}")
        await exited
        self._release_job()
        await self._drain()
        self._proc = None
        ran = loop.time() - run.started
        error = run.last_error or f"cloudflared exited with code {proc.returncode}"
        self._update(state="down", url=self._fixed_url(), error=error, pid=None)
        why = f"cloudflared (pid {proc.pid}) exited with code {proc.returncode} after {ran:.1f} s"
        if run.last_error:
            why += f" ({run.last_error})"
        healthy = run.up_at is not None and loop.time() - run.up_at >= self.healthy_after_s
        return _Outcome(healthy, why)

    # -- output --------------------------------------------------------------------------

    async def _read(self, stream: asyncio.StreamReader | None, run: _Run) -> None:
        if stream is None:
            return
        while True:
            try:
                raw = await stream.readline()
            except ValueError:  # longer than LINE_LIMIT: the reader dropped what it had
                self._log.debug("party tunnel: cloudflared wrote an overlong line; dropped")
                continue
            except OSError:  # the pipe broke along with the process
                return
            if not raw:
                return
            self._on_line(raw.decode("utf-8", "replace"), run)

    def _on_line(self, line: str, run: _Run) -> None:
        text = redact(line.strip())
        if not text:
            return
        if self._stopping:
            self._log.debug("cloudflared: %s", text)
            return
        is_error = bool(_ERROR_LEVEL_RE.search(f" {text} "))
        if REGISTERED in text and not is_error:
            self._log.debug("cloudflared: %s", text)
            if run.up_at is None:
                run.up_at = asyncio.get_running_loop().time()
                self._log.info(
                    "party tunnel up: %s", self._status.url or "connected, no address yet"
                )
            self._update(state="up", error=None)
            run.up.set()
            return
        # The address first: a quick tunnel's random words may well include "error".
        if self._config.mode == "quick" and run.url is None and not is_error:
            match = _QUICK_URL_RE.search(text)
            if match is not None and match.group(1).lower() != "api":
                run.url = match.group(0).lower()
                self._log.debug("cloudflared: %s", text)
                self._log.info("party tunnel address: %s", run.url)
                self._update(url=run.url)
                return
        if (is_error or _ERROR_WORD_RE.search(text)) and not any(b in text for b in _BENIGN):
            run.last_error = _clip(_LEVEL_PREFIX_RE.sub("", text, count=1))
            self._log.warning("cloudflared: %s", text)
            self._update(error=run.last_error)
            return
        self._log.debug("cloudflared: %s", text)
