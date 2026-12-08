"""hub/edge_process.py: finding, parsing, supervising and stopping hub-edge.

The process tests run a FAKE edge: a small stdlib-only Python script that follows the
hub-edge process contract (READY line on stdout, JSON logs on stderr, stop on stdin EOF,
SIGTERM or Ctrl-Break, exit codes 0/1/2) and can be told to misbehave. It runs on the
base interpreter (no venv launcher in between), so the pid the supervisor signals and
kills is the fake itself. Nothing here binds a port or sends a datagram.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from hub import edge_process as ep
from hub.config import EdgeConfig
from hub.edge_process import (
    EdgeNotFound,
    EdgeProcess,
    EdgeStartError,
    parse_edge_line,
    parse_ready,
    probe_edge_binary,
    slog_level,
)

FAKE_EDGE_SOURCE = r'''
"""A stand-in for hub-edge that follows its process contract (tests only)."""
import argparse, json, os, signal, sys, threading, time, urllib.error, urllib.request


def log(level, msg, **fields):
    record = {"time": "2026-10-25T12:00:00.000Z", "level": level, "msg": msg}
    record.update(fields)
    sys.stderr.write(json.dumps(record) + "\n")
    sys.stderr.flush()


def note(path, text):
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text + "\n")


def bump(path):
    if not path:
        return 1
    try:
        with open(path, encoding="utf-8") as fh:
            count = int(fh.read() or 0)
    except FileNotFoundError:
        count = 0
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(str(count + 1))
    return count + 1


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", default="ready",
                   choices=["ready", "noready", "exit0", "exit1", "exit2", "panic"])
    p.add_argument("--events")
    p.add_argument("--state")
    p.add_argument("--crash-times", type=int, default=0)
    p.add_argument("--crash-after", type=float, default=0.0)
    p.add_argument("--ignore-stdin", action="store_true")
    p.add_argument("--ignore-signals", action="store_true")
    p.add_argument("--noise", action="store_true")
    p.add_argument("--check-bridge", action="store_true")
    p.add_argument("--dump-env", action="store_true")
    a = p.parse_args()
    if a.mode == "exit0":
        return 0
    count = bump(a.state)
    note(a.events, "start %d %d" % (os.getpid(), count))
    url = os.environ.get("HUB_BRIDGE_URL", "")
    token = os.environ.get("HUB_BRIDGE_TOKEN", "")
    if a.mode == "exit2" or not url or not token:
        log("ERROR", "invalid environment", err="HUB_BRIDGE_URL is required")
        return 2
    if a.mode == "panic":
        sys.stderr.write("panic: boom\n\ngoroutine 1 [running]:\nmain.main()\n")
        sys.stderr.flush()
        return 2
    if a.mode == "exit1" or count <= a.crash_times:
        log("ERROR", "hub-edge failed",
            err="gRPC listener: listen tcp4 127.0.0.1:50010: bind: address already in use")
        return 1
    if a.dump_env:
        for key in sorted(os.environ):
            if key.upper().startswith(("HUB_", "BEATPORT", "SPOTIFY")):
                note(a.events, "env %s=%s" % (key.upper(), os.environ[key]))
    if a.check_bridge:
        req = urllib.request.Request(
            url + "/bridge/v1/info", headers={"Authorization": "Bearer " + token})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                info = json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            log("ERROR", "hub-edge failed", err="the core refused GET /info: %d" % exc.code)
            return 1
        note(a.events, "info " + info["library_uuid"])
    log("INFO", "hub-edge starting", version="fake", name="Fake", count=count)
    if a.noise:
        print("hello from the fake edge", flush=True)
        sys.stderr.write("a raw stderr line\n")
        sys.stderr.flush()
        log("WARN", "HUB_EDGE_ALLOW is empty: every client on the network is allowed")
    if a.mode != "noready":
        grpc, http, disc = (os.environ.get("HUB_EDGE_PORTS") or "0,0,-1").split(",")
        ports = {"grpc": int(grpc) or 40000 + count, "http": int(http) or 41000 + count,
                 "discovery": int(disc)}
        print("HUB_EDGE_READY " + json.dumps(ports, separators=(",", ":")), flush=True)
    reasons = []
    stopped = threading.Event()

    def stop(reason):
        reasons.append(reason)
        stopped.set()

    for name in ("SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        if a.ignore_signals:
            signal.signal(sig, signal.SIG_IGN)
        else:
            signal.signal(sig, lambda s, f, name=name: stop(name))
    if not (a.ignore_stdin or a.ignore_signals):
        def watch():
            sys.stdin.buffer.read()
            stop("stdin")
        threading.Thread(target=watch, daemon=True).start()
    started = time.monotonic()
    while not stopped.wait(0.02):
        if a.crash_after and time.monotonic() - started >= a.crash_after:
            log("ERROR", "hub-edge failed", err="the server stopped")
            return 1
    note(a.events, "stop " + reasons[0])
    log("INFO", "hub-edge stopped", reason=reasons[0])
    return 0


code = main()
sys.stdout.flush()
sys.stderr.flush()
# Not sys.exit: interpreter shutdown stalls on the stdin thread's buffered reader.
os._exit(code)
'''

TOKEN = "fake-bridge-token-0123456789"


def fake_python() -> str:
    """The real interpreter: a venv's python.exe on Windows is a launcher that runs it
    as a child, which would put a second process between the supervisor and the fake."""
    base = getattr(sys, "_base_executable", None)
    return base if base and os.path.isfile(base) else sys.executable


def write_fake_edge(directory: Path) -> Path:
    path = directory / "fake_edge.py"
    path.write_text(FAKE_EDGE_SOURCE, encoding="utf-8")
    return path


def fake_edge_command(script: Path, *args: str) -> list[str]:
    return [fake_python(), "-I", "-S", str(script), *args]


def read_events(path: Path) -> list[str]:
    try:
        return path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []


async def eventually(predicate: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


@pytest.fixture
def events(tmp_path: Path) -> Path:
    return tmp_path / "events.txt"


@pytest.fixture
def fake(tmp_path: Path, events: Path) -> Callable[..., list[str]]:
    """``fake("--mode", "exit1")``: the argv of a fake edge writing to ``events``."""
    script = write_fake_edge(tmp_path)

    def command(*args: str) -> list[str]:
        return fake_edge_command(script, "--events", str(events), *args)

    return command


def edge_env(**extra: str) -> dict[str, str]:
    env = dict(os.environ)
    env.update(HUB_BRIDGE_URL="http://127.0.0.1:9", HUB_BRIDGE_TOKEN=TOKEN, HUB_EDGE_PORTS="0,0,-1")
    env.update(extra)
    return env


def fast_config(**overrides: Any) -> EdgeConfig:
    values: dict[str, Any] = {
        "ready_timeout_s": 10.0,
        "restart_initial_s": 0.05,
        "restart_max_s": 0.2,
        "stop_timeout_s": 5.0,
    }
    values.update(overrides)
    return EdgeConfig(**values)


@pytest.fixture
def quick_signal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(EdgeProcess, "signal_after_s", 0.2)


# --------------------------------------------------------------------------------------
# Parsing
# --------------------------------------------------------------------------------------


def test_parse_ready() -> None:
    assert parse_ready('HUB_EDGE_READY {"grpc":50010,"http":50020,"discovery":11224}') == {
        "grpc": 50010,
        "http": 50020,
        "discovery": 11224,
    }
    # Discovery -1 (off), extra keys ignored, a trailing \r tolerated.
    assert parse_ready('HUB_EDGE_READY {"grpc":1,"http":2,"discovery":-1,"x":3}\r') == {
        "grpc": 1,
        "http": 2,
        "discovery": -1,
    }


@pytest.mark.parametrize(
    "line",
    [
        "",
        "hello",
        "HUB_EDGE_READY",
        "HUB_EDGE_READY {not json}",
        'HUB_EDGE_READY {"grpc":1,"http":2}',
        'HUB_EDGE_READY {"grpc":"1","http":2,"discovery":3}',
        'HUB_EDGE_READY {"grpc":true,"http":2,"discovery":3}',
        'HUB_EDGE_READY {"grpc":70000,"http":2,"discovery":3}',
        'HUB_EDGE_READY {"grpc":-1,"http":2,"discovery":3}',
        'HUB_EDGE_READY {"grpc":0,"http":2,"discovery":3}',
        'HUB_EDGE_READY {"grpc":1,"http":2,"discovery":-2}',
        'HUB_EDGE_READY {"grpc":1,"http":2,"discovery":0}',
        "HUB_EDGE_READY [1,2,3]",
        'xHUB_EDGE_READY {"grpc":1,"http":2,"discovery":3}',
    ],
)
def test_parse_ready_rejects(line: str) -> None:
    assert parse_ready(line) is None


@pytest.mark.parametrize(
    ("value", "level"),
    [
        ("DEBUG", logging.DEBUG),
        ("INFO", logging.INFO),
        ("info", logging.INFO),
        ("WARN", logging.WARNING),
        ("WARNING", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("ERROR+4", logging.CRITICAL),
        ("INFO+2", 25),
        ("DEBUG-4", logging.DEBUG),
        (8, logging.ERROR),
        ("LOUD", logging.INFO),
        (None, logging.INFO),
        (True, logging.INFO),
    ],
)
def test_slog_level(value: object, level: int) -> None:
    assert slog_level(value) == level


def test_parse_edge_line_json() -> None:
    entry = parse_edge_line(
        '{"time":"2026-10-25T11:35:06.6+01:00","level":"WARN","msg":"refused a client",'
        '"client":"10.0.0.9","name":"Hub","level2":1,"group":{"a":1},"_x":2}'
    )
    assert entry.structured
    assert entry.level == logging.WARNING
    assert entry.msg == "refused a client"
    # time/level/msg are the record's own; names a LogRecord owns get an edge_ prefix.
    assert entry.fields == {
        "client": "10.0.0.9",
        "edge_name": "Hub",
        "level2": 1,
        "group": {"a": 1},
        "edge__x": 2,
    }


def test_parse_edge_line_slog_text() -> None:
    entry = parse_edge_line(
        'time=2026-10-25T11:35:06.607+01:00 level=ERROR msg="invalid environment"'
        ' err="HUB_BRIDGE_URL is required\\nHUB_BRIDGE_TOKEN is required" port=50010'
    )
    assert entry.structured
    assert entry.level == logging.ERROR
    assert entry.msg == "invalid environment"
    assert entry.fields == {
        "err": "HUB_BRIDGE_URL is required\nHUB_BRIDGE_TOKEN is required",
        "port": "50010",
    }


@pytest.mark.parametrize(
    ("line", "level"),
    [
        ("some text from a library", logging.WARNING),
        ("a=b c=d", logging.WARNING),  # key=value but not a slog record
        ("level=INFO msg=hi but then words", logging.WARNING),
        ("[1, 2]", logging.WARNING),
        ("panic: runtime error: index out of range [3] with length 3", logging.ERROR),
        ("fatal error: concurrent map writes", logging.ERROR),
    ],
)
def test_parse_edge_line_raw(line: str, level: int) -> None:
    entry = parse_edge_line(line)
    assert not entry.structured
    assert entry.level == level
    assert entry.msg == line
    assert entry.fields == {}


# --------------------------------------------------------------------------------------
# Finding the binary
# --------------------------------------------------------------------------------------


@pytest.fixture(params=["windows", "posix"])
def platform(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Both code paths on any OS: binary names and spawn flags follow ``_on_windows``."""
    on_windows = request.param == "windows"
    monkeypatch.setattr(ep, "_on_windows", lambda: on_windows)
    return str(request.param)


def make_binary(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"\x7fELF fake")
    path.chmod(0o755)
    return path


def test_binary_name(platform: str) -> None:
    assert ep.binary_name() == ("hub-edge.exe" if platform == "windows" else "hub-edge")
    hint = ep.build_hint(Path("/repo"))
    assert "go build -o " + ep.binary_name() + " ./cmd/hub-edge" in hint
    assert "[edge] enabled = false" in hint


def test_locate_auto_order(platform: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ep, "_executable", lambda path: True)
    monkeypatch.setattr(ep.shutil, "which", lambda name: None)
    name = ep.binary_name()
    in_bin = make_binary(tmp_path / "bin" / name)
    assert ep.locate_edge_binary(repo_root=tmp_path) == in_bin
    in_edge = make_binary(tmp_path / "edge" / name)
    assert ep.locate_edge_binary(repo_root=tmp_path) == in_edge  # edge/ comes first


def test_locate_falls_back_to_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    on_path = make_binary(tmp_path / "somewhere" / "hub-edge")
    looked_up: list[str] = []

    def which(name: str) -> str:
        looked_up.append(name)
        return str(on_path)

    monkeypatch.setattr(ep.shutil, "which", which)
    assert ep.locate_edge_binary(repo_root=tmp_path / "repo") == on_path
    assert looked_up == ["hub-edge"]  # which() adds .exe on Windows itself


def test_locate_missing_explains_how_to_build(
    platform: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ep.shutil, "which", lambda name: None)
    with pytest.raises(EdgeNotFound) as caught:
        ep.locate_edge_binary(repo_root=tmp_path)
    message = str(caught.value)
    assert str(tmp_path / "edge" / ep.binary_name()) in message
    assert str(tmp_path / "bin" / ep.binary_name()) in message
    assert "on PATH" in message
    assert "go build" in message


def test_locate_explicit(tmp_path: Path) -> None:
    binary = make_binary(tmp_path / "custom" / "my-edge")
    assert ep.locate_edge_binary(binary) == binary
    assert ep.locate_edge_binary(str(binary)) == binary
    with pytest.raises(EdgeNotFound, match=r"\[edge\] binary.*go build"):
        ep.locate_edge_binary(tmp_path / "missing" / "hub-edge")
    with pytest.raises(EdgeNotFound):
        ep.locate_edge_binary(tmp_path)  # a directory is not a binary


def test_locate_not_executable_on_posix(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ep, "_on_windows", lambda: False)
    monkeypatch.setattr(ep, "_executable", lambda path: False)
    monkeypatch.setattr(ep.shutil, "which", lambda name: None)
    binary = make_binary(tmp_path / "edge" / "hub-edge")
    with pytest.raises(EdgeNotFound, match="chmod"):
        ep.locate_edge_binary(binary)
    with pytest.raises(EdgeNotFound, match="chmod"):
        ep.locate_edge_binary(repo_root=tmp_path)


def test_resolve_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    binary = make_binary(tmp_path / "hub-edge")
    monkeypatch.setattr(ep, "locate_edge_binary", lambda explicit=None, repo_root=None: binary)
    assert ep.resolve_command(None) == [str(binary)]
    assert ep.resolve_command(binary) == [str(binary)]
    assert ep.resolve_command(["python", Path("x.py"), "--mode", "ready"]) == [
        "python",
        "x.py",
        "--mode",
        "ready",
    ]
    with pytest.raises(ValueError):
        ep.resolve_command([])


def test_spawn_options_and_stop_signal(platform: str) -> None:
    if platform == "windows":
        assert ep.spawn_options() == {"creationflags": 0x200}  # CREATE_NEW_PROCESS_GROUP
        assert ep.stop_signal() == 1  # CTRL_BREAK_EVENT
    else:
        assert ep.spawn_options() == {"start_new_session": True}
        assert ep.stop_signal() == signal.SIGTERM


# --------------------------------------------------------------------------------------
# The stop sequence, on both platforms, with a scripted process
# --------------------------------------------------------------------------------------


class ScriptedProc:
    """Stands in for asyncio.subprocess.Process in ``_terminate``: records what it got
    and exits on what ``exits_on`` names ("stdin", "signal")."""

    pid = 4242

    def __init__(self, exits_on: set[str], *, signal_error: Exception | None = None) -> None:
        self.exits_on = exits_on
        self.signal_error = signal_error
        self.calls: list[str] = []
        self.returncode: int | None = None
        self._exited = asyncio.Event()
        self.stdin = self

    def close(self) -> None:  # stdin.close()
        self.calls.append("stdin closed")
        self._maybe_exit("stdin", 0)

    def send_signal(self, sig: int) -> None:
        self.calls.append(f"signal {int(sig)}")
        if self.signal_error is not None:
            raise self.signal_error
        self._maybe_exit("signal", 0)

    def kill(self) -> None:
        self.calls.append("kill")
        self.returncode = -9
        self._exited.set()

    def _maybe_exit(self, cause: str, code: int) -> None:
        if cause in self.exits_on and self.returncode is None:
            self.returncode = code
            self._exited.set()

    async def wait(self) -> int:
        await self._exited.wait()
        assert self.returncode is not None
        return self.returncode


async def terminate(edge: EdgeProcess, proc: ScriptedProc) -> float:
    exited = asyncio.ensure_future(proc.wait())
    started = time.monotonic()
    await edge._terminate(proc, exited)  # type: ignore[arg-type]
    assert exited.done()
    return time.monotonic() - started


async def test_terminate_stdin_first(platform: str, quick_signal: None) -> None:
    proc = ScriptedProc({"stdin"})
    await terminate(EdgeProcess(["x"], config=fast_config()), proc)
    assert proc.calls == ["stdin closed"]


async def test_terminate_then_signal(platform: str, quick_signal: None) -> None:
    proc = ScriptedProc({"signal"})
    elapsed = await terminate(EdgeProcess(["x"], config=fast_config()), proc)
    expected = 1 if platform == "windows" else int(signal.SIGTERM)  # CTRL_BREAK_EVENT
    assert proc.calls == ["stdin closed", f"signal {expected}"]
    assert 0.15 <= elapsed < 2.0


async def test_terminate_then_kill(platform: str, quick_signal: None) -> None:
    proc = ScriptedProc(set())
    elapsed = await terminate(EdgeProcess(["x"], config=fast_config(stop_timeout_s=0.6)), proc)
    expected = 1 if platform == "windows" else int(signal.SIGTERM)
    assert proc.calls == ["stdin closed", f"signal {expected}", "kill"]
    assert 0.5 <= elapsed < 3.0


async def test_terminate_when_the_signal_cannot_be_sent(
    quick_signal: None, caplog: pytest.LogCaptureFixture
) -> None:
    # Windows without a console: GenerateConsoleCtrlEvent fails; the kill still comes.
    caplog.set_level(logging.INFO, logger="hub.edge_process")
    proc = ScriptedProc(set(), signal_error=OSError(6, "The handle is invalid"))
    await terminate(EdgeProcess(["x"], config=fast_config(stop_timeout_s=0.5)), proc)
    assert proc.calls[-1] == "kill"
    assert "could not signal hub-edge" in caplog.text


# --------------------------------------------------------------------------------------
# The real thing, with the fake edge
# --------------------------------------------------------------------------------------


async def test_ready_logs_and_graceful_stop(
    fake: Callable[..., list[str]], events: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    edge = EdgeProcess(fake("--noise"), env=edge_env(), config=fast_config())
    ports = await edge.start()
    try:
        assert ports == {"grpc": 40001, "http": 41001, "discovery": -1}
        assert edge.ports == ports
        assert edge.running and edge.pid is not None
        assert edge.argv == fake("--noise")
        await eventually(lambda: "a raw stderr line" in caplog.text)
    finally:
        await edge.stop()
    assert not edge.running and edge.pid is None and edge.ports is None
    assert edge.returncode == 0
    assert edge.restarts == 0 and not edge.gave_up
    assert read_events(events)[-1] == "stop stdin"  # the graceful path: stdin EOF

    edge_records = [r for r in caplog.records if r.name == "hub.edge"]
    starting = next(r for r in edge_records if r.getMessage() == "hub-edge starting")
    assert starting.levelno == logging.INFO
    assert starting.__dict__["version"] == "fake"
    assert starting.__dict__["edge_name"] == "Fake"
    assert starting.__dict__["count"] == 1
    allow = next(r for r in edge_records if "HUB_EDGE_ALLOW" in r.getMessage())
    assert allow.levelno == logging.WARNING
    raw = next(r for r in edge_records if r.getMessage() == "a raw stderr line")
    assert raw.levelno == logging.WARNING
    assert any(r.getMessage() == "stdout: hello from the fake edge" for r in edge_records)
    assert not any("HUB_EDGE_READY" in r.getMessage() for r in edge_records)
    assert any(r.getMessage() == "hub-edge stopped" for r in edge_records)


async def test_environment_is_passed(fake: Callable[..., list[str]], events: Path) -> None:
    edge = EdgeProcess(
        fake("--dump-env"), env=edge_env(HUB_EDGE_NAME="Hub Test"), config=fast_config()
    )
    await edge.start()
    await edge.stop()
    lines = read_events(events)
    assert f"env HUB_BRIDGE_TOKEN={TOKEN}" in lines
    assert "env HUB_EDGE_PORTS=0,0,-1" in lines
    assert "env HUB_EDGE_NAME=Hub Test" in lines


async def test_ready_timeout_stops_it_and_restarts(
    fake: Callable[..., list[str]], events: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="hub.edge_process")
    edge = EdgeProcess(
        fake("--mode", "noready"), env=edge_env(), config=fast_config(ready_timeout_s=0.5)
    )
    started = time.monotonic()
    assert await edge.start() is None
    assert time.monotonic() - started < 5.0
    try:
        assert "printed no HUB_EDGE_READY line within 0.5 s" in caplog.text
        assert read_events(events)[1] == "stop stdin"  # stopped gracefully, not killed
        await eventually(lambda: edge.restarts >= 1)
        assert not edge.gave_up
    finally:
        await edge.stop()


async def test_restart_backoff_doubles_up_to_the_max(
    fake: Callable[..., list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Crashes 0.3 s after READY: not misstarts (fast_exit_s is shorter), plain crashes.
    monkeypatch.setattr(EdgeProcess, "fast_exit_s", 0.1)
    edge = EdgeProcess(fake("--crash-after", "0.3"), env=edge_env(), config=fast_config())
    delays: list[float] = []

    async def no_sleep(delay: float) -> bool:
        delays.append(delay)
        return not edge._stop.is_set()

    edge._sleep = no_sleep  # type: ignore[method-assign]
    assert await edge.start() == {"grpc": 40001, "http": 41001, "discovery": -1}
    try:
        await eventually(lambda: edge.restarts >= 4, timeout=20.0)
    finally:
        await edge.stop()
    assert delays[:4] == [0.05, 0.1, 0.2, 0.2]
    assert not edge.gave_up


async def test_backoff_starts_over_after_a_healthy_run(
    fake: Callable[..., list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(EdgeProcess, "fast_exit_s", 0.1)
    monkeypatch.setattr(EdgeProcess, "healthy_after_s", 0.3)
    edge = EdgeProcess(fake("--crash-after", "0.6"), env=edge_env(), config=fast_config())
    delays: list[float] = []

    async def no_sleep(delay: float) -> bool:
        delays.append(delay)
        return not edge._stop.is_set()

    edge._sleep = no_sleep  # type: ignore[method-assign]
    await edge.start()
    try:
        await eventually(lambda: edge.restarts >= 3, timeout=20.0)
    finally:
        await edge.stop()
    assert delays[:3] == [0.05, 0.05, 0.05]


async def test_gives_up_on_a_bad_environment(
    fake: Callable[..., list[str]], events: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    edge = EdgeProcess(fake("--mode", "exit2"), env=edge_env(), config=fast_config())
    assert await edge.start() is None
    await eventually(lambda: edge.gave_up)
    assert edge.restarts == 0
    assert edge.returncode == 2
    assert edge.failure is not None
    assert "rejected its environment" in edge.failure
    assert "HUB_BRIDGE_URL is required" in edge.failure  # the edge's own error
    critical = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    assert critical and "not restarted" in critical[0].getMessage()
    assert len([line for line in read_events(events) if line.startswith("start")]) == 1
    await edge.stop()  # nothing left to stop; must not fail


async def test_gives_up_after_repeated_misstarts(
    fake: Callable[..., list[str]], events: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    edge = EdgeProcess(fake("--mode", "exit1"), env=edge_env(), config=fast_config())
    assert await edge.start() is None
    await eventually(lambda: edge.gave_up)
    assert edge.restarts == EdgeProcess.max_fast_failures - 1
    assert len([line for line in read_events(events) if line.startswith("start")]) == 3
    assert edge.failure is not None
    for words in ("3 times in a row", "Engine DJ", "eaas-probe", "50010/50020"):
        assert words in edge.failure
    assert "address already in use" in edge.failure
    assert "restarting it in 0.05 s" in caplog.text
    await edge.stop()


async def test_misstarts_then_recovers(fake: Callable[..., list[str]], tmp_path: Path) -> None:
    state = tmp_path / "state.txt"
    edge = EdgeProcess(
        fake("--crash-times", "2", "--state", str(state)), env=edge_env(), config=fast_config()
    )
    assert await edge.start() is None  # the first run failed; the supervisor goes on
    try:
        ports = await edge.wait_ready(timeout=15.0)
        assert ports == {"grpc": 40003, "http": 41003, "discovery": -1}
        assert edge.restarts == 2
        assert not edge.gave_up
    finally:
        await edge.stop()


async def test_a_panic_is_a_crash_not_a_bad_environment(
    fake: Callable[..., list[str]], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    edge = EdgeProcess(fake("--mode", "panic"), env=edge_env(), config=fast_config())
    assert await edge.start() is None
    try:
        await eventually(lambda: edge.restarts >= 2)
        assert not edge.gave_up
    finally:
        await edge.stop()
    edge_records = [r for r in caplog.records if r.name == "hub.edge"]
    panic = next(r for r in edge_records if r.getMessage() == "panic: boom")
    assert panic.levelno == logging.ERROR
    trace = next(r for r in edge_records if r.getMessage() == "goroutine 1 [running]:")
    assert trace.levelno == logging.ERROR
    assert "exited with code 2" in caplog.text


async def test_stop_with_the_platform_signal(
    fake: Callable[..., list[str]],
    events: Path,
    quick_signal: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The fake ignores stdin, so only Ctrl-Break (Windows) or SIGTERM (POSIX) stops it."""
    caplog.set_level(logging.INFO, logger="hub.edge_process")
    edge = EdgeProcess(fake("--ignore-stdin"), env=edge_env(), config=fast_config())
    await edge.start()
    await edge.stop()
    if "could not signal hub-edge" in caplog.text:
        pytest.skip("this session has no console to deliver Ctrl-Break through")
    expected = "SIGBREAK" if sys.platform == "win32" else "SIGTERM"
    assert read_events(events)[-1] == f"stop {expected}"
    assert edge.returncode == 0


async def test_kill_when_it_will_not_stop(
    fake: Callable[..., list[str]],
    events: Path,
    quick_signal: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="hub.edge_process")
    edge = EdgeProcess(
        fake("--ignore-signals"), env=edge_env(), config=fast_config(stop_timeout_s=1.0)
    )
    await edge.start()
    started = time.monotonic()
    await edge.stop()
    elapsed = time.monotonic() - started
    assert 0.9 <= elapsed < 6.0
    assert "did not stop within 1 s; killing it" in caplog.text
    assert edge.returncode != 0
    assert not any(line.startswith("stop") for line in read_events(events))


async def test_stop_during_the_backoff_is_prompt(fake: Callable[..., list[str]]) -> None:
    edge = EdgeProcess(
        fake("--mode", "exit1"),
        env=edge_env(),
        config=fast_config(restart_initial_s=30.0, restart_max_s=60.0),
    )
    assert await edge.start() is None  # now sleeping 30 s before the first restart
    started = time.monotonic()
    await edge.stop()
    assert time.monotonic() - started < 2.0
    assert edge.restarts == 0 and not edge.gave_up


async def test_lifecycle_misuse(fake: Callable[..., list[str]]) -> None:
    edge = EdgeProcess(fake(), env=edge_env(), config=fast_config())
    await edge.stop()  # before start: nothing to do
    assert await edge.wait_ready(0.01) is None
    edge = EdgeProcess(fake(), env=edge_env(), config=fast_config())
    await edge.start()
    try:
        with pytest.raises(RuntimeError):
            await edge.start()
        assert await edge.wait_ready(0.01) == {"grpc": 40001, "http": 41001, "discovery": -1}
    finally:
        await edge.stop()
        await edge.stop()


async def test_start_error_when_it_cannot_be_executed(tmp_path: Path) -> None:
    edge = EdgeProcess([str(tmp_path / "no-such-hub-edge.exe")], config=fast_config())
    with pytest.raises(EdgeStartError, match="could not run"):
        await edge.start()
    assert edge.gave_up and edge.restarts == 0
    await edge.stop()


async def test_missing_binary_is_reported_before_spawning(tmp_path: Path) -> None:
    edge = EdgeProcess(tmp_path / "missing" / "hub-edge", config=fast_config())
    with pytest.raises(EdgeNotFound, match="go build"):
        await edge.start()


def test_probe(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    script = write_fake_edge(tmp_path)
    # HUB_* variables of the caller never reach the probed binary.
    monkeypatch.setenv("HUB_BRIDGE_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("HUB_BRIDGE_TOKEN", TOKEN)
    ok, detail = probe_edge_binary(fake_edge_command(script))
    assert ok, detail
    assert "rejected an empty environment" in detail
    ok, detail = probe_edge_binary(fake_edge_command(script, "--mode", "exit0"))
    assert not ok
    assert "exited with code 0" in detail
    ok, detail = probe_edge_binary([str(tmp_path / "nothing-here.exe")])
    assert not ok
    assert "cannot be run" in detail
    with pytest.raises(EdgeNotFound):
        probe_edge_binary(tmp_path / "missing-hub-edge")


# --------------------------------------------------------------------------------------
# Rebuilding a stale repo-local binary (a fake go command; nothing is compiled)
# --------------------------------------------------------------------------------------

FAKE_GO_SOURCE = r"""
import json, os, sys
args = sys.argv[1:]
out = args[args.index("-o") + 1]
with open(os.environ["FAKE_GO_LOG"], "a", encoding="utf-8") as fh:
    fh.write(json.dumps({"args": args, "cwd": os.getcwd()}) + "\n")
fail = os.environ.get("FAKE_GO_FAIL", "")
if fail == "always" or (fail == "locked" and os.path.basename(out).startswith("hub-edge.exe")):
    sys.stderr.write("open " + out + ": The process cannot access the file because it is"
                     " being used by another process.\n" if fail == "locked" else "syntax error\n")
    sys.exit(1)
with open(out, "wb") as fh:
    fh.write(b"rebuilt")
"""


def fake_repo(tmp_path: Path) -> tuple[Path, Path]:
    """<tmp>/engine-link/edge (go.mod replacing a module at <tmp>/lib) and its binary,
    with every source an hour older than the binary."""
    root = tmp_path / "engine-link"
    edge_dir = root / "edge"
    (edge_dir / "cmd" / "hub-edge").mkdir(parents=True)
    (edge_dir / "go.mod").write_text(
        "module engine-link/edge\n\nreplace (\n\tlib => ../../lib // local\n"
        "\tother v1.0.0 => example.com/other v1.0.1\n)\n",
        encoding="utf-8",
    )
    (edge_dir / "cmd" / "hub-edge" / "main.go").write_text("package main\n", encoding="utf-8")
    (tmp_path / "lib" / ".git").mkdir(parents=True)
    (tmp_path / "lib" / "lib.go").write_text("package lib\n", encoding="utf-8")
    (tmp_path / "lib" / ".git" / "x.go").write_text("ignored\n", encoding="utf-8")
    (tmp_path / "lib" / "README.md").write_text("not a source\n", encoding="utf-8")
    binary = make_binary(edge_dir / ep.binary_name())
    old = time.time() - 3600
    for path in tmp_path.rglob("*"):
        if path.is_file() and path != binary:
            os.utime(path, (old, old))
    return root, binary


def touch_later(path: Path) -> None:
    later = time.time() + 60
    os.utime(path, (later, later))


@pytest.fixture
def fake_go(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[list[str], Path]:
    script = tmp_path / "fake_go.py"
    script.write_text(FAKE_GO_SOURCE, encoding="utf-8")
    calls = tmp_path / "go-calls.jsonl"
    monkeypatch.setenv("FAKE_GO_LOG", str(calls))
    return [sys.executable, str(script)], calls


def go_calls(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_staleness_follows_edge_and_the_replaced_module(tmp_path: Path) -> None:
    root, binary = fake_repo(tmp_path)
    assert ep.replaced_module_dirs(root / "edge") == [(tmp_path / "lib").resolve()]
    assert ep.newer_edge_source(binary, repo_root=root) is None
    touch_later(tmp_path / "lib" / ".git" / "x.go")  # hidden directories do not count
    touch_later(tmp_path / "lib" / "README.md")
    assert ep.newer_edge_source(binary, repo_root=root) is None
    touch_later(tmp_path / "lib" / "lib.go")
    assert ep.newer_edge_source(binary, repo_root=root) == (tmp_path / "lib" / "lib.go").resolve()
    os.utime(binary, (time.time() + 120, time.time() + 120))
    touch_later(root / "edge" / "go.mod")  # older than the binary now
    assert ep.newer_edge_source(binary, repo_root=root) is None


def test_refresh_builds_only_a_stale_binary(
    tmp_path: Path, fake_go: tuple[list[str], Path], caplog: pytest.LogCaptureFixture
) -> None:
    go, calls = fake_go
    root, binary = fake_repo(tmp_path)
    assert not ep.refresh_edge_binary(binary, repo_root=root, go=go)
    assert go_calls(calls) == []  # up to date: go is not run
    touch_later(root / "edge" / "cmd" / "hub-edge" / "main.go")
    caplog.set_level(logging.INFO)
    assert ep.refresh_edge_binary(binary, repo_root=root, go=go)
    [call] = go_calls(calls)
    assert call["args"] == ["build", "-o", str(binary.resolve()), "./cmd/hub-edge"]
    assert Path(call["cwd"]) == (root / "edge").resolve()
    assert binary.read_bytes() == b"rebuilt"
    assert ep.newer_edge_source(binary, repo_root=root) is None
    assert "rebuilding it" in caplog.text and "hub-edge rebuilt" in caplog.text


def test_refresh_falls_back_to_the_existing_binary(
    tmp_path: Path,
    fake_go: tuple[list[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    go, calls = fake_go
    root, binary = fake_repo(tmp_path)
    touch_later(tmp_path / "lib" / "lib.go")
    monkeypatch.setenv("FAKE_GO_FAIL", "always")
    assert not ep.refresh_edge_binary(binary, repo_root=root, go=go)
    assert binary.read_bytes() == b"\x7fELF fake"
    assert "rebuilding hub-edge failed (go build exited with code 1: syntax error)" in caplog.text
    # Not the repo-local build ([edge] binary, Docker, a Pi): never built, only a warning.
    other = make_binary(tmp_path / "elsewhere" / ep.binary_name())
    os.utime(other, (time.time() - 7200, time.time() - 7200))
    assert not ep.refresh_edge_binary(other, repo_root=root, go=go)
    assert len(go_calls(calls)) == 1
    assert "not the repo-local build" in caplog.text
    # Without Go on PATH.
    monkeypatch.setattr(ep.shutil, "which", lambda name: None)
    assert not ep.refresh_edge_binary(binary, repo_root=root)
    assert "Go is not on PATH" in caplog.text
    assert ep.edge_staleness(binary, repo_root=root) == (
        (tmp_path / "lib" / "lib.go").resolve(),
        False,
    )


def test_refresh_swaps_a_binary_that_is_in_use(
    tmp_path: Path, fake_go: tuple[list[str], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    go, calls = fake_go
    monkeypatch.setattr(ep, "_on_windows", lambda: True)
    root, binary = fake_repo(tmp_path / "w")
    binary = binary.rename(binary.with_name("hub-edge.exe"))
    monkeypatch.setattr(ep, "repo_edge_binary", lambda repo_root=root: binary)
    touch_later(tmp_path / "w" / "lib" / "lib.go")
    monkeypatch.setenv("FAKE_GO_FAIL", "locked")
    assert ep.refresh_edge_binary(binary, repo_root=root, go=go)
    outputs = [Path(call["args"][2]).name for call in go_calls(calls)]
    assert outputs == ["hub-edge.exe", "hub-edge.new.exe"]
    assert binary.read_bytes() == b"rebuilt"
    assert not binary.with_name("hub-edge.new.exe").exists()
