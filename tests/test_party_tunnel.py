"""hub/party/tunnel.py: the supervised cloudflared, and finding it.

A FAKE cloudflared runs instead of the real one: a small stdlib-only Python script that
prints what cloudflared prints (a trycloudflare.com address, "Registered tunnel
connection", ERR lines) on stderr and records its argv and the tunnel-related part of its
environment. It runs on the base interpreter (no venv launcher in between), so the pid
the tunnel stops is the fake itself. Nothing here opens a tunnel or touches the network.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig, PartyTunnelConfig
from hub.party.models import TunnelStatus
from hub.party.tunnel import (
    CONFIG_TEXT,
    NOT_FOUND,
    Tunnel,
    child_environment,
    find_cloudflared,
    tunnel_argv,
)

LOG = logging.getLogger("test.party.tunnel")
ORIGIN = "http://127.0.0.1:8770"
TOKEN = "named-tunnel-token-0123456789abcdef"

FAKE_CLOUDFLARED = r'''
"""A stand-in for cloudflared (tests only). argv: <state dir> <mode> then cloudflared's."""
import json, os, sys, time

state, mode, args = sys.argv[1], sys.argv[2], sys.argv[3:]
count_path = os.path.join(state, "count")
try:
    with open(count_path, encoding="utf-8") as fh:
        count = int(fh.read() or 0) + 1
except FileNotFoundError:
    count = 1
with open(count_path, "w", encoding="utf-8") as fh:
    fh.write(str(count))
prefixes = ("TUNNEL_", "HUB_", "BEATPORT_", "SPOTIFY_", "PARTY_", "MY_")
env = {k.upper(): v for k, v in os.environ.items() if k.upper().startswith(prefixes)}
with open(os.path.join(state, "run-%d.json" % count), "w", encoding="utf-8") as fh:
    json.dump({"argv": args, "pid": os.getpid(), "env": env}, fh)


def say(level, text):
    sys.stderr.write("2026-12-08T20:00:00Z %s %s\n" % (level, text))
    sys.stderr.flush()


say("INF", "Requesting new quick Tunnel on trycloudflare.com...")
if mode == "named":
    say("ERR", "echoing the token " + os.environ.get("TUNNEL_TOKEN", "(none)"))
if mode in ("quick", "crash-first"):
    say("ERR", 'failed to request: Post "https://api.trycloudflare.com/tunnel": refused')
    say("INF", "|  https://run-%d-error-words.trycloudflare.com  |" % count)
if mode != "noregister":
    say("INF", "Registered tunnel connection connIndex=0 ip=198.41.200.13 protocol=http2")
if mode == "crash-first" and count == 1:
    time.sleep(0.3)
    say("ERR", "Connection terminated error=boom")
    sys.exit(1)
beat = os.path.join(state, "beat-%d" % count)
for i in range(3000):  # about a minute; stop() ends it long before
    with open(beat, "w", encoding="utf-8") as fh:
        fh.write(str(i))
    time.sleep(0.02)
'''


def fake_python() -> str:
    """The real interpreter: a venv's python.exe on Windows is a launcher that runs it
    as a child, which would put a second process between the tunnel and the fake."""
    base = getattr(sys, "_base_executable", None)
    return base if base and os.path.isfile(base) else sys.executable


class Fake:
    """The fake's argv prefix (``find_binary``) and what its runs recorded."""

    def __init__(self, directory: Path, mode: str) -> None:
        self.state = directory / "state"
        self.state.mkdir()
        self.script = directory / "fake_cloudflared.py"
        self.script.write_text(FAKE_CLOUDFLARED, encoding="utf-8")
        self.mode = mode
        self.lookups = 0

    def find(self) -> list[str]:
        self.lookups += 1
        return [fake_python(), "-I", "-S", str(self.script), str(self.state), self.mode]

    def runs(self) -> int:
        try:
            return int((self.state / "count").read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            return 0

    def run(self, n: int) -> dict[str, Any]:
        data: dict[str, Any] = json.loads((self.state / f"run-{n}.json").read_text("utf-8"))
        return data

    def beat(self, n: int) -> str:
        try:
            return (self.state / f"beat-{n}").read_text(encoding="utf-8")
        except FileNotFoundError:
            return ""


def fast(**overrides: Any) -> PartyTunnelConfig:
    values: dict[str, Any] = {
        "ready_timeout_s": 10.0,
        "restart_initial_s": 0.05,
        "restart_max_s": 0.2,
        "stop_timeout_s": 5.0,
    }
    values.update(overrides)
    return PartyTunnelConfig(**values)


async def eventually(predicate: Callable[[], bool], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


async def assert_stopped(fake: Fake, n: int) -> None:
    """The fake's run ``n`` writes a heartbeat every 20 ms while it lives."""
    first = fake.beat(n)
    await asyncio.sleep(0.3)
    assert fake.beat(n) == first, "the fake cloudflared is still running"


def states(seen: list[TunnelStatus]) -> list[str]:
    out: list[str] = []
    for status in seen:
        if not out or out[-1] != status.state:
            out.append(status.state)
    return out


# --------------------------------------------------------------------------------------
# Quick tunnels
# --------------------------------------------------------------------------------------


async def test_quick_tunnel_goes_up_restarts_with_a_new_address_and_stops(
    tmp_path: Path,
) -> None:
    fake = Fake(tmp_path, "crash-first")
    seen: list[TunnelStatus] = []
    tunnel = Tunnel(
        config=fast(),
        origin_url=ORIGIN,
        token=None,
        find_binary=fake.find,
        on_change=seen.append,
        log=LOG,
    )
    await tunnel.start()
    assert tunnel.status.state == "starting" and tunnel.status.mode == "quick"
    try:
        await eventually(lambda: tunnel.status.url == "https://run-2-error-words.trycloudflare.com")
        await eventually(lambda: tunnel.status.state == "up")
        status = tunnel.status
        assert status.pid == fake.run(2)["pid"] and status.error is None
        assert status.since is not None and status.since <= time.time()
    finally:
        await tunnel.stop()

    # starting, up at the first address, down when it exited, then the second run.
    assert states(seen) == ["starting", "up", "down", "starting", "up", "off"]
    urls = [s.url for s in seen if s.state == "up"]
    assert urls[0] == "https://run-1-error-words.trycloudflare.com"  # not api.trycloudflare
    assert urls[-1] == "https://run-2-error-words.trycloudflare.com"
    down = next(s for s in seen if s.state == "down")
    assert down.url is None and down.pid is None
    assert down.error == "Connection terminated error=boom"
    assert fake.lookups == 2  # find_binary is asked before every start

    run = fake.run(1)
    argv = run["argv"]
    assert argv[:2] == ["tunnel", "--config"]  # never the user's ~/.cloudflared/config.yml
    assert argv[3:] == ["--no-autoupdate", "--protocol", "http2", "--url", ORIGIN]
    assert Path(argv[2]).name == "cloudflared.yml"
    assert not Path(argv[2]).parent.exists()  # its temporary directory went with stop()
    assert run["env"].get("TUNNEL_TRANSPORT_PROTOCOL") == "http2"
    assert "TUNNEL_TOKEN" not in run["env"]

    assert tunnel.status == TunnelStatus(mode="quick", state="off", since=tunnel.status.since)
    await assert_stopped(fake, 2)
    await tunnel.stop()  # idempotent
    assert tunnel.status.state == "off"


async def test_no_connection_in_time_is_an_error_and_cloudflared_is_restarted(
    tmp_path: Path,
) -> None:
    fake = Fake(tmp_path, "noregister")
    seen: list[TunnelStatus] = []
    tunnel = Tunnel(
        config=fast(ready_timeout_s=0.5, protocol="auto"),
        origin_url=ORIGIN,
        token=None,
        find_binary=fake.find,
        on_change=seen.append,
        log=LOG,
    )
    await tunnel.start()
    try:
        await eventually(lambda: fake.runs() >= 2)
        await eventually(lambda: fake.beat(2) != "")
    finally:
        await tunnel.stop()
    error = next(s for s in seen if s.state == "error")
    assert error.error is not None and error.error.startswith("no tunnel connection within 0.5 s")
    assert "--protocol" not in fake.run(1)["argv"]  # auto: cloudflared's own choice
    await assert_stopped(fake, 1)
    await assert_stopped(fake, 2)


# --------------------------------------------------------------------------------------
# Named tunnels
# --------------------------------------------------------------------------------------


async def test_named_tunnel_gets_its_token_in_the_environment_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    fake = Fake(tmp_path, "named")
    seen: list[TunnelStatus] = []
    hub_env = {
        **os.environ,
        "BEATPORT_PASSWORD": "beatport-pw-123",
        "SPOTIFY_CLIENT_ID": "client-id-123",
        "HUB_BRIDGE_TOKEN": "bridge-token-123",
        "TUNNEL_URL": "http://127.0.0.1:8771",  # the DJ port must never be published
        "PARTY_TUNNEL_TOKEN": TOKEN,
        "MY_API_KEY": "key-123",
        "MY_SETTING": "kept",
    }
    tunnel = Tunnel(
        config=fast(mode="named", hostname="https://Requests.Example.com/", protocol="quic"),
        origin_url=ORIGIN,
        token=TOKEN,
        find_binary=fake.find,
        on_change=seen.append,
        log=LOG,
        env=hub_env,
        config_file=tmp_path / "data" / "party" / "cloudflared.yml",
    )
    with caplog.at_level(logging.DEBUG, logger=LOG.name):
        await tunnel.start()
        assert tunnel.status.url == "https://requests.example.com"
        try:
            await eventually(lambda: tunnel.status.state == "up")
        finally:
            await tunnel.stop()

    run = fake.run(1)
    config_file = tmp_path / "data" / "party" / "cloudflared.yml"
    assert run["argv"] == [
        "tunnel",
        "--config",
        str(config_file),
        "--no-autoupdate",
        "--protocol",
        "quic",
        "run",
    ]
    assert config_file.read_text(encoding="utf-8") == CONFIG_TEXT
    assert run["env"] == {
        "TUNNEL_TOKEN": TOKEN,
        "TUNNEL_TRANSPORT_PROTOCOL": "quic",
        "MY_SETTING": "kept",
    }
    assert TOKEN not in caplog.text
    # The token cloudflared echoed is masked in the error the DJ page shows.
    errors = [s.error for s in seen if s.error]
    assert errors and all(TOKEN not in e for e in errors)
    assert any(e == "echoing the token ***" for e in errors)
    assert all(s.url == "https://requests.example.com" for s in seen if s.state != "off")
    await assert_stopped(fake, 1)


@pytest.mark.parametrize(
    ("mode", "hostname", "token", "state", "problem"),
    [
        ("named", "", TOKEN, "error", "needs hostname"),
        ("named", "requests.example.com", None, "error", "hub secrets set party.tunnel_token"),
        ("named", "bad host/name", TOKEN, "error", "is not a hostname"),
        ("off", "", None, "off", None),
    ],
)
async def test_nothing_runs_without_a_usable_configuration(
    tmp_path: Path, mode: str, hostname: str, token: str | None, state: str, problem: str | None
) -> None:
    fake = Fake(tmp_path, "named")
    tunnel = Tunnel(
        config=fast(mode=mode, hostname=hostname),
        origin_url=ORIGIN,
        token=token,
        find_binary=fake.find,
        on_change=lambda status: None,
        log=LOG,
    )
    await tunnel.start()
    await asyncio.sleep(0.1)
    status = tunnel.status
    assert (status.state, status.pid, status.url) == (state, None, None)
    if problem is None:
        assert status.error is None
    else:
        assert status.error is not None and problem in status.error
    assert fake.lookups == 0 and fake.runs() == 0
    await tunnel.stop()
    assert tunnel.status.state == "off" and tunnel.status.error is None


# --------------------------------------------------------------------------------------
# A missing binary, a failing listener
# --------------------------------------------------------------------------------------


async def test_missing_binary_is_an_error_until_it_appears(tmp_path: Path) -> None:
    fake = Fake(tmp_path, "quick")
    lookups: list[bool] = []

    def find_binary() -> list[str] | None:
        lookups.append(True)
        return fake.find() if len(lookups) >= 3 else None  # downloaded meanwhile

    seen: list[TunnelStatus] = []

    def on_change(status: TunnelStatus) -> None:
        seen.append(status)
        raise RuntimeError("a listener bug must not stop the tunnel")

    tunnel = Tunnel(
        config=fast(),
        origin_url=ORIGIN,
        token=None,
        find_binary=find_binary,
        on_change=on_change,
        log=LOG,
    )
    await tunnel.start()
    try:
        await eventually(lambda: tunnel.status.state == "up")
    finally:
        await tunnel.stop()
    assert seen[1].state == "error" and seen[1].error == NOT_FOUND
    assert len(lookups) == 3
    assert states(seen) == ["starting", "error", "starting", "up", "off"]
    await assert_stopped(fake, 1)


# --------------------------------------------------------------------------------------
# Tied to the hub's lifetime (Windows)
# --------------------------------------------------------------------------------------


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Objects")
async def test_cloudflared_dies_when_its_job_handle_closes(tmp_path: Path) -> None:
    """The hub dying closes the job handle; closing it here stands in for that."""
    fake = Fake(tmp_path, "quick")
    tunnel = Tunnel(
        config=fast(
            restart_initial_s=30.0, restart_max_s=30.0
        ),  # no second run while this test looks
        origin_url=ORIGIN,
        token=None,
        find_binary=fake.find,
        on_change=lambda status: None,
        log=LOG,
    )
    await tunnel.start()
    try:
        await eventually(lambda: tunnel.status.state == "up")
        await eventually(lambda: fake.beat(1) != "")
        job = tunnel._job
        assert job is not None
        job.close()
        await eventually(lambda: tunnel.status.state == "down")
        await assert_stopped(fake, 1)
    finally:
        await tunnel.stop()


# --------------------------------------------------------------------------------------
# Environment, argv and lookup
# --------------------------------------------------------------------------------------


def test_tunnel_argv_passes_the_hubs_config_file_first(tmp_path: Path) -> None:
    config_file = tmp_path / "cloudflared.yml"
    prefix = ["cloudflared"]
    assert tunnel_argv(prefix, fast(), ORIGIN, config_file=config_file) == [
        "cloudflared",
        "tunnel",
        "--config",
        str(config_file),
        "--no-autoupdate",
        "--protocol",
        "http2",
        "--url",
        ORIGIN,
    ]
    named = fast(mode="named", hostname="requests.example.com", protocol="auto")
    assert tunnel_argv(prefix, named, ORIGIN, config_file=config_file) == [
        "cloudflared",
        "tunnel",
        "--config",
        str(config_file),
        "--no-autoupdate",
        "run",
    ]


# --------------------------------------------------------------------------------------


def test_child_environment() -> None:
    base = {
        "PATH": "/usr/bin",
        "HTTPS_PROXY": "http://proxy:3128",
        "hub_config": "x",
        "Tunnel_Origin_Cert": "x",
        "GITHUB_TOKEN": "x",
        "SPOTIFY_SP_DC": "x",
    }
    assert child_environment(base) == {"PATH": "/usr/bin", "HTTPS_PROXY": "http://proxy:3128"}
    named = child_environment(base, token=TOKEN, protocol="http2")
    assert named["TUNNEL_TOKEN"] == TOKEN and named["TUNNEL_TRANSPORT_PROTOCOL"] == "http2"


def test_find_cloudflared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    exe = "cloudflared.exe" if sys.platform == "win32" else "cloudflared"

    def put(directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / exe
        path.write_bytes(b"#!/bin/sh\n")
        path.chmod(0o755)
        return path

    on_path = put(tmp_path / "path-bin")
    managed = put(tmp_path / "tools" / "cloudflared" / "2026.12.0")
    explicit = put(tmp_path / "explicit")
    monkeypatch.setenv("PATH", str(on_path.parent))

    def config(binary: Path | None = None, tool_path: Path | None = None) -> HubConfig:
        return HubConfig.model_validate(
            {
                "party": {"tunnel": {"binary": str(binary) if binary else ""}},
                "tools": {"cloudflared": {"path": str(tool_path) if tool_path else ""}},
            }
        )

    assert find_cloudflared(config(explicit, managed)) == [str(explicit)]
    assert find_cloudflared(config(tmp_path / "missing" / exe, managed)) == [str(managed)]
    assert find_cloudflared(config(tool_path=managed.parent)) == [str(managed)]  # a directory
    found = find_cloudflared(config())
    assert found is not None and Path(found[0]).resolve() == on_path.resolve()
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    assert find_cloudflared(config()) is None
