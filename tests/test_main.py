"""hub/main.py: run_hub end to end, its startup and shutdown order, the CLI commands, and
the ``[edge]`` section of hub/config.py.

run_hub runs in-process on loopback with the Local provider over copies of the audio
fixtures. The edge is either off, the fake edge of test_edge_process (a stdlib script
that follows the process contract), or, when Go is installed, the real hub-edge built
into a temporary directory and started with ports 0,0,-1 (free loopback ports, no
discovery). Secrets never touch the OS keyring here.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping
from pathlib import Path
from typing import Any, ClassVar

import httpx
import pytest
from pydantic import ValidationError

import hub.main as main
from hub import __version__
from hub.bridge import BridgeServer
from hub.config import EdgeConfig, HubConfig, load_config
from hub.core.background import BackgroundTasks
from hub.core.catalog import Catalog
from hub.core.clock import SystemClock
from hub.core.ids import IdRegistry
from hub.core.models import Capability, Track
from hub.core.registry import ProviderRegistry
from hub.core.runner import ThreadRunner
from hub.core.service import HubCore
from hub.core.wanted import WantedList
from hub.edge_process import EdgeNotFound, EdgeProcess, probe_edge_binary
from hub.main import HubHandle, cli, run_hub
from hub.providers.base import AuthExpired, BaseProvider, ProviderContext
from hub.providers.local import LocalProvider
from hub.resolve.audio_cache import AudioCache
from hub.resolve.chain import ResolverChain
from hub.resolve.local import LocalResolver
from hub.storage.db import Database
from hub.storage.secrets import env_var_name
from tests.conftest import AUDIO_FIXTURES
from tests.test_edge_process import eventually, fake_edge_command, read_events, write_fake_edge
from tests.test_logs import restore_logging  # noqa: F401 (autouse: logging state is reset)

REPO_ROOT = Path(__file__).resolve().parent.parent


class ScannedLocalProvider(LocalProvider):
    """Local, ready once its first scan is done. The real one scans in the background
    and does not notify the core afterwards, so a list made during that scan (the core's
    first tree build makes one) stays cached empty for a minute."""

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        await self.wait_scanned(timeout=15)


PROVIDERS: dict[str, Callable[[], Any]] = {"local": ScannedLocalProvider}
RESOLVERS: dict[str, Callable[[], Any]] = {"local": LocalResolver}
FAKE_PORTS = {"grpc": 40001, "http": 41001, "discovery": -1}
BUDGET = {"X-Hub-Budget-Ms": "3000"}


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """No OS keyring (the detection is stubbed to "none usable" and recorded), no config
    or secrets from the developer's shell."""
    monkeypatch.setenv(main.KEYRING_ENV, "0")
    monkeypatch.delenv("HUB_CONFIG", raising=False)
    for name in main.HUB_SECRETS:
        monkeypatch.delenv(env_var_name(name), raising=False)
    detections: list[int] = []

    def no_keyring() -> None:
        detections.append(1)
        return None

    monkeypatch.setattr("hub.storage.secrets._usable_keyring", no_keyring)
    return detections


def music_dir(tmp_path: Path) -> Path:
    music = tmp_path / "music"
    music.mkdir(parents=True, exist_ok=True)
    for source in sorted(AUDIO_FIXTURES.iterdir()):
        shutil.copy(source, music / source.name)
    return music


def _merge(base: dict[str, Any], extra: Mapping[str, Any]) -> dict[str, Any]:
    for key, value in extra.items():
        if isinstance(value, Mapping) and isinstance(base.get(key), dict):
            _merge(base[key], value)
        else:
            base[key] = value
    return base


def hub_config(tmp_path: Path, **sections: Any) -> HubConfig:
    data: dict[str, Any] = {
        "server": {
            "data_dir": str(tmp_path / "data"),
            "bind_ip": "127.0.0.1",
            "display_name": "Test Hub",
        },
        "providers": {"local": {"paths": [str(music_dir(tmp_path))], "rescan_interval_s": 0}},
        "logging": {"json_logs": True, "level": "INFO"},
        "edge": {
            "ready_timeout_s": 15,
            "restart_initial_s": 0.05,
            "restart_max_s": 0.2,
            "stop_timeout_s": 5,
        },
    }
    return HubConfig.model_validate(_merge(data, sections))


async def run_until_ready(
    config: HubConfig,
    check: Callable[[HubHandle], Awaitable[Any]],
    *,
    providers: Mapping[str, Callable[[], Any]] = PROVIDERS,
    **kwargs: Any,
) -> Any:
    """run_hub until ``check(handle)`` has run in ``ready``; returns what it returned."""
    stop = asyncio.Event()
    result: dict[str, Any] = {}

    async def ready(handle: HubHandle) -> None:
        try:
            result["value"] = await check(handle)
        finally:
            stop.set()

    await asyncio.wait_for(
        run_hub(
            config,
            provider_factories=providers,
            resolver_factories=RESOLVERS,
            stop_event=stop,
            ready=ready,
            **kwargs,
        ),
        timeout=90,
    )
    assert "value" in result, "ready() did not finish"
    return result["value"]


def auth(handle: HubHandle) -> dict[str, str]:
    return {"Authorization": f"Bearer {handle.bridge_token}", **BUDGET}


async def collection_numbers(client: httpx.AsyncClient, handle: HubHandle) -> list[int]:
    """The wire numbers of the collection (Local's All tracks) once the scan has run."""
    deadline = time.monotonic() + 30
    while True:
        resp = await client.post("/list", json={"id": ""}, headers=auth(handle))
        assert resp.status_code == 200, resp.text
        tracks = resp.json()["tracks"]
        if len(tracks) == 6 or time.monotonic() > deadline:
            return sorted(t["number"] for t in tracks)
        await asyncio.sleep(0.1)


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Records the lifecycle calls run_hub makes, in order."""
    recorded: list[str] = []

    def spy(cls: type, method: str, label: str) -> None:
        original = getattr(cls, method)
        if asyncio.iscoroutinefunction(original):

            async def async_wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
                recorded.append(label)
                return await original(self, *args, **kwargs)

            monkeypatch.setattr(cls, method, async_wrapper)
        else:

            def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
                recorded.append(label)
                return original(self, *args, **kwargs)

            monkeypatch.setattr(cls, method, wrapper)

    for cls, method, label in [
        (Database, "open", "db.open"),
        (IdRegistry, "load", "ids.load"),
        (AudioCache, "start", "audio.start"),
        (ProviderRegistry, "start", "providers.start"),
        (ResolverChain, "start", "resolvers.start"),
        (HubCore, "start", "core.start"),
        (BridgeServer, "start", "bridge.start"),
        (EdgeProcess, "start", "edge.start"),
        (EdgeProcess, "stop", "edge.stop"),
        (BridgeServer, "stop", "bridge.stop"),
        (HubCore, "stop", "core.stop"),
        (ResolverChain, "stop", "resolvers.stop"),
        (ProviderRegistry, "stop", "providers.stop"),
        (AudioCache, "close", "audio.close"),
        (BackgroundTasks, "close", "background.close"),
        (ThreadRunner, "shutdown", "runner.shutdown"),
        (Database, "close", "db.close"),
    ]:
        spy(cls, method, label)
    return recorded


STARTUP = [
    "db.open",
    "ids.load",
    "audio.start",
    "providers.start",
    "resolvers.start",
    "core.start",
    "bridge.start",
    "edge.start",
]
SHUTDOWN = [
    "edge.stop",
    "bridge.stop",
    "core.stop",
    "resolvers.stop",
    "providers.stop",
    "audio.close",
    "background.close",
    "runner.shutdown",
    "db.close",
]


@pytest.fixture
def fake_edge(tmp_path: Path) -> tuple[Callable[..., list[str]], Path]:
    script = write_fake_edge(tmp_path)
    events = tmp_path / "events.txt"

    def command(*args: str) -> list[str]:
        return fake_edge_command(script, "--events", str(events), *args)

    return command, events


# --------------------------------------------------------------------------------------
# [edge] in the config
# --------------------------------------------------------------------------------------


def test_edge_config_defaults_and_validation() -> None:
    edge = HubConfig().edge
    assert edge == EdgeConfig(
        enabled=True,
        binary=None,
        ready_timeout_s=20,
        restart_initial_s=1,
        restart_max_s=60,
        stop_timeout_s=5,
        log_level="info",
    )
    assert EdgeConfig(binary="  ").binary is None  # type: ignore[arg-type]
    assert EdgeConfig(log_level="WARNING").log_level == "warn"  # type: ignore[arg-type]
    assert EdgeConfig(log_level=" Debug ").log_level == "debug"  # type: ignore[arg-type]
    for bad in (
        {"restart_initial_s": 10, "restart_max_s": 5},
        {"ready_timeout_s": 0},
        {"stop_timeout_s": -1},
        {"log_level": "loud"},
        {"port": 50010},
    ):
        with pytest.raises(ValidationError):
            EdgeConfig.model_validate(bad)
    with pytest.raises(ValidationError):
        HubConfig.model_validate({"edge": {"enabeld": False}})


def test_load_config_resolves_the_edge_binary(tmp_path: Path) -> None:
    etc = tmp_path / "etc"
    etc.mkdir()
    path = etc / "config.toml"
    path.write_text('[edge]\nbinary = "bin/hub-edge"\n', encoding="utf-8")
    assert load_config(path).edge.binary == (etc / "bin" / "hub-edge").resolve()
    absolute = tmp_path / "elsewhere" / "hub-edge"
    path.write_text(f"[edge]\nbinary = '{absolute}'\nenabled = false\n", encoding="utf-8")
    config = load_config(path)
    assert config.edge.binary == absolute
    assert not config.edge.enabled
    path.write_text("[edge]\nlog_level = 'error'\n", encoding="utf-8")
    assert load_config(path).edge.binary is None
    assert load_config(path).edge.log_level == "error"


def test_keyring_switch() -> None:
    assert main.keyring_enabled({})
    assert main.keyring_enabled({"HUB_SECRETS_KEYRING": "1"})
    for off in ("0", "false", "No", " off "):
        assert not main.keyring_enabled({"HUB_SECRETS_KEYRING": off})


def test_edge_base_environment() -> None:
    env = main.edge_base_environment(
        {
            "PATH": "/bin",
            "SYSTEMROOT": "C:\\Windows",
            "HUB_EDGE_PORTS": "1,2,3",
            "hub_bridge_token": "stale",
            "HUB_CONFIG": "/etc/hub.toml",
            "HUB_SECRETS_KEYRING": "0",
            "BEATPORT_PASSWORD": "secret",
            "BEATPORT_USERNAME": "dj",
            "SPOTIFY_SP_DC": "cookie",
            "SPOTIFY_TOKEN": "{}",
        }
    )
    assert env == {
        "PATH": "/bin",
        "SYSTEMROOT": "C:\\Windows",
        "HUB_CONFIG": "/etc/hub.toml",
        "HUB_SECRETS_KEYRING": "0",
    }


def test_edge_command(tmp_path: Path) -> None:
    config = HubConfig()
    assert main.edge_command(config, ["python", Path("fake.py")]) == ["python", "fake.py"]
    binary = tmp_path / "hub-edge.exe"
    binary.write_bytes(b"MZ")
    binary.chmod(0o755)
    assert main.edge_command(config, binary) == [str(binary)]
    config.edge.binary = binary
    assert main.edge_command(config) == [str(binary)]
    config.edge.binary = tmp_path / "missing"
    with pytest.raises(EdgeNotFound, match="go build"):
        main.edge_command(config)
    with pytest.raises(EdgeNotFound):
        main.edge_command(config, [])


# --------------------------------------------------------------------------------------
# run_hub
# --------------------------------------------------------------------------------------


async def test_run_hub_serves_the_bridge_without_an_edge(tmp_path: Path) -> None:
    config = hub_config(tmp_path)
    data_dir = tmp_path / "data"  # already absolute
    seen: dict[str, Any] = {}

    async def check(handle: HubHandle) -> list[int]:
        assert handle.edge is None and handle.edge_ports is None and handle.edge_pid is None
        assert handle.data_dir == data_dir
        assert (data_dir / main.DB_FILENAME).is_file()
        assert uuid.UUID(handle.library_uuid)
        assert handle.registry.ids() == ["local"]
        assert handle.resolvers.ids() == ["local"]
        assert handle.bridge_url.startswith("http://127.0.0.1:")
        assert handle.bridge_token not in repr(handle)
        async with httpx.AsyncClient(
            base_url=handle.bridge_url + "/bridge/v1", trust_env=False, timeout=10
        ) as client:
            denied = await client.get("/info")
            assert denied.status_code == 401
            info = await client.get("/info", headers=auth(handle))
            assert info.status_code == 200
            assert info.json()["library_uuid"] == handle.library_uuid
            assert info.json()["name"] == "Test Hub"
            numbers = await collection_numbers(client, handle)
        seen.update(url=handle.bridge_url, db=handle.db)
        return numbers

    numbers = await run_until_ready(config, check, edge=False)
    assert len(numbers) == 6
    # Everything is shut down: the bridge no longer answers, the database is closed.
    # (Windows reports a refused loopback connection only after ~2 s of retries.)
    async with httpx.AsyncClient(trust_env=False, timeout=0.5) as client:
        with pytest.raises((httpx.ConnectError, httpx.ConnectTimeout)):
            await client.get(seen["url"] + "/bridge/v1/info")
    with pytest.raises(RuntimeError):
        seen["db"].writer  # noqa: B018


async def test_ids_survive_a_restart(tmp_path: Path) -> None:
    config = hub_config(tmp_path)

    async def check(handle: HubHandle) -> tuple[str, list[int]]:
        async with httpx.AsyncClient(
            base_url=handle.bridge_url + "/bridge/v1", trust_env=False, timeout=10
        ) as client:
            return handle.library_uuid, await collection_numbers(client, handle)

    first = await run_until_ready(config, check, edge=False)
    second = await run_until_ready(config, check, edge=False)
    assert len(first[1]) == 6
    assert first == second


@pytest.mark.parametrize("json_logs", [True, False])
async def test_run_hub_supervises_the_edge(
    tmp_path: Path,
    fake_edge: tuple[Callable[..., list[str]], Path],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    json_logs: bool,
) -> None:
    caplog.set_level(logging.INFO)
    command, events = fake_edge
    monkeypatch.setenv("BEATPORT_PASSWORD", "must-not-reach-the-edge")
    monkeypatch.setenv("HUB_EDGE_PORTS", "1,2,3")  # a stale shell value must not leak either
    config = hub_config(
        tmp_path,
        server={"allow_clients": ["192.168.1.0/24", "10.0.0.0/8"]},
        edge={"log_level": "debug"},
        eaas={"software_version": "9.9.9"},
        logging={"json_logs": json_logs},
    )

    async def check(handle: HubHandle) -> tuple[str, str, str]:
        assert handle.edge_ports == FAKE_PORTS
        assert handle.edge is not None and handle.edge.running
        assert handle.edge_pid == handle.edge.pid
        return handle.library_uuid, handle.bridge_url, handle.bridge_token

    library_uuid, url, token = await run_until_ready(
        config,
        check,
        edge_binary=command("--check-bridge", "--dump-env"),
        edge_ports=(0, 0, -1),
    )
    lines = read_events(events)
    env = dict(line.removeprefix("env ").split("=", 1) for line in lines if line.startswith("env "))
    assert env == {
        "HUB_BRIDGE_URL": url,
        "HUB_BRIDGE_TOKEN": token,
        "HUB_EDGE_ID": library_uuid,
        "HUB_EDGE_NAME": "Test Hub",
        "HUB_EDGE_VERSION": "9.9.9",
        "HUB_EDGE_BIND": "127.0.0.1",
        "HUB_EDGE_ALLOW": "192.168.1.0/24,10.0.0.0/8",
        "HUB_EDGE_PORTS": "0,0,-1",
        "HUB_EDGE_LOG": "json" if json_logs else "text",
        "HUB_EDGE_CAPS_MS": "search=3000,filters=3000,list=4000",
        "HUB_EDGE_LOG_LEVEL": "debug",
        "HUB_EDGE_WRITE_BACK": "1",
        "HUB_SECRETS_KEYRING": "0",
    }
    assert f"info {library_uuid}" in lines  # the edge reached the bridge with the token
    assert lines[-1] == "stop stdin"  # and was stopped gracefully at shutdown
    assert any(
        r.name == "hub.edge" and r.getMessage() == "hub-edge starting" for r in caplog.records
    )
    assert token not in caplog.text


async def test_startup_and_shutdown_order(
    tmp_path: Path, fake_edge: tuple[Callable[..., list[str]], Path], calls: list[str]
) -> None:
    command, _events = fake_edge

    async def check(handle: HubHandle) -> None:
        assert calls == STARTUP

    await run_until_ready(hub_config(tmp_path), check, edge_binary=command(), edge_ports=(0, 0, -1))
    assert calls == STARTUP + SHUTDOWN


async def test_a_failed_startup_stops_what_started(
    tmp_path: Path, calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(self: HubCore) -> None:
        raise RuntimeError("the core broke")

    monkeypatch.setattr(HubCore, "start", broken)
    ready: list[HubHandle] = []
    with pytest.raises(RuntimeError, match="the core broke"):
        await run_hub(
            hub_config(tmp_path),
            provider_factories=PROVIDERS,
            resolver_factories=RESOLVERS,
            edge=False,
            stop_event=asyncio.Event(),
            ready=ready.append,
        )
    assert not ready
    assert calls == [
        "db.open",
        "ids.load",
        "audio.start",
        "providers.start",
        "resolvers.start",
        *SHUTDOWN[2:],  # core.stop onwards: no bridge, no edge
    ]


async def test_stop_during_startup(
    tmp_path: Path, fake_edge: tuple[Callable[..., list[str]], Path], calls: list[str]
) -> None:
    command, events = fake_edge
    stop = asyncio.Event()
    ready: list[HubHandle] = []
    task = asyncio.ensure_future(
        run_hub(
            hub_config(tmp_path, edge={"ready_timeout_s": 60}),
            provider_factories=PROVIDERS,
            resolver_factories=RESOLVERS,
            edge_binary=command("--mode", "noready"),
            edge_ports=(0, 0, -1),
            stop_event=stop,
            ready=ready.append,
        )
    )
    await eventually(lambda: any(line.startswith("start") for line in read_events(events)))
    started = time.monotonic()
    stop.set()
    await asyncio.wait_for(task, timeout=30)
    assert time.monotonic() - started < 10
    assert not ready
    assert calls == STARTUP + SHUTDOWN
    assert read_events(events)[-1] == "stop stdin"


async def test_cancelling_run_hub_shuts_it_down(tmp_path: Path, calls: list[str]) -> None:
    up = asyncio.Event()
    task = asyncio.ensure_future(
        run_hub(
            hub_config(tmp_path),
            provider_factories=PROVIDERS,
            resolver_factories=RESOLVERS,
            edge=False,
            ready=lambda handle: up.set(),
        )
    )
    await asyncio.wait_for(up.wait(), timeout=30)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls[-len(SHUTDOWN) + 2 :] == SHUTDOWN[2:]


async def test_ready_errors_propagate_after_shutdown(tmp_path: Path, calls: list[str]) -> None:
    def ready(handle: HubHandle) -> None:
        raise ValueError("ready failed")

    with pytest.raises(ValueError, match="ready failed"):
        await run_hub(
            hub_config(tmp_path),
            provider_factories=PROVIDERS,
            resolver_factories=RESOLVERS,
            edge=False,
            stop_event=asyncio.Event(),
            ready=ready,
        )
    assert calls[-1] == "db.close"


class BrokenProvider(BaseProvider):
    id = "broken"
    title = "Broken"
    capabilities = frozenset({Capability.SEARCH})

    async def start(self, ctx: ProviderContext) -> None:
        raise RuntimeError("cannot start")


async def test_failing_providers_are_not_fatal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def check(handle: HubHandle) -> tuple[list[str], dict[str, str]]:
        return handle.registry.ids(), handle.registry.skipped()

    ids, skipped = await run_until_ready(
        hub_config(tmp_path),
        check,
        providers={"local": ScannedLocalProvider, "broken": BrokenProvider},
        edge=False,
    )
    assert ids == ["local"]
    assert "broken" in skipped

    async def registry_down(self: ProviderRegistry) -> None:
        raise RuntimeError("the registry broke")

    monkeypatch.setattr(ProviderRegistry, "start", registry_down)
    ids, _ = await run_until_ready(hub_config(tmp_path / "again"), check, edge=False)
    assert ids == []


async def test_a_missing_edge_fails_before_anything_starts(
    tmp_path: Path, calls: list[str]
) -> None:
    config = hub_config(tmp_path, edge={"binary": str(tmp_path / "nope" / "hub-edge.exe")})
    with pytest.raises(EdgeNotFound, match="go build"):
        await run_hub(config, stop_event=asyncio.Event())
    assert calls == []
    assert not (tmp_path / "data").exists()


async def test_resolver_http_is_made_on_first_use(monkeypatch: pytest.MonkeyPatch) -> None:
    made: list[httpx.AsyncClient] = []

    def make() -> httpx.AsyncClient:
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: httpx.Response(200, text="ok"))
        )
        made.append(client)
        return client

    monkeypatch.setattr(main, "make_shared_client", make)
    owner = main._ResolverHttp(SystemClock())
    http = owner.client_for("ytdlp")
    assert made == []
    assert (await http.get("https://example.invalid/a")).text == "ok"
    assert (await http.post("https://example.invalid/b")).status_code == 200
    assert (await http.request("PUT", "https://example.invalid/c")).status_code == 200
    assert len(made) == 1
    await owner.aclose()
    assert made[0].is_closed
    with pytest.raises(RuntimeError):
        await owner.client_for("cache").get("https://example.invalid/")


# --------------------------------------------------------------------------------------
# hub run: signals and the process exit
# --------------------------------------------------------------------------------------


async def test_signals_request_a_graceful_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    exits: list[int] = []
    monkeypatch.setattr(main, "_hard_exit", exits.append)
    restore = main._install_signal_handlers(loop, stop)
    try:
        if sys.platform == "win32":
            handler = signal.getsignal(signal.SIGBREAK)
            assert callable(handler)
            handler(signal.SIGBREAK, None)
            await asyncio.wait_for(stop.wait(), timeout=5)
            handler(signal.SIGINT, None)
        else:
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(stop.wait(), timeout=5)
            os.kill(os.getpid(), signal.SIGINT)
        await eventually(lambda: exits == [130], timeout=5)
    finally:
        restore()
    if sys.platform == "win32":
        assert signal.getsignal(signal.SIGBREAK) is not handler


def test_exit_hard_when_worker_threads_hang(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(main, "RUNNER_THREAD_PREFIX", "hub-sync-test")
    exits: list[int] = []
    monkeypatch.setattr(main, "_hard_exit", exits.append)
    release = threading.Event()
    stuck = threading.Thread(target=release.wait, name="hub-sync-test_0", daemon=True)
    stuck.start()
    try:
        assert main.busy_runner_threads(0.05) == ["hub-sync-test_0"]
        main._exit_hard_if_stuck(3, timeout=0.05)
        assert exits == [3]
    finally:
        release.set()
        stuck.join()
    main._exit_hard_if_stuck(0, timeout=0.05)
    assert exits == [3]


def write_config(tmp_path: Path, extra: str = "") -> Path:
    music = music_dir(tmp_path)
    path = tmp_path / "config.toml"
    path.write_text(
        "[server]\n"
        'data_dir = "data"\n'
        'bind_ip = "127.0.0.1"\n'
        'display_name = "CLI Hub"\n'
        "[providers.local]\n"
        f"paths = ['{music}']\n"
        "rescan_interval_s = 0\n"
        "[providers.youtube]\nenabled = false\n"
        "[providers.spotify]\nenabled = false\n"
        "[providers.beatport]\nenabled = false\n" + extra,
        encoding="utf-8",
    )
    return path


def test_hub_run_command_stops_on_a_signal(tmp_path: Path) -> None:
    """``python -m hub run`` for real: JSON logs on stderr, a graceful stop on Ctrl-Break
    (Windows) or SIGTERM (POSIX), exit code 0."""
    config = write_config(tmp_path, "[edge]\nenabled = false\n")
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", main.KEYRING_ENV: "0"}
    options: dict[str, Any] = (
        {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}  # type: ignore[attr-defined]
        if sys.platform == "win32"
        else {"start_new_session": True}
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "hub", "run", "--config", str(config)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        cwd=REPO_ROOT,
        **options,
    )
    lines: list[str] = []
    try:
        assert proc.stderr is not None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            line = proc.stderr.readline().decode("utf-8", "replace")
            if not line:
                break
            lines.append(line)
            if "hub running" in line:
                break
        assert any("hub running" in line for line in lines), "".join(lines)
        stop = signal.CTRL_BREAK_EVENT if sys.platform == "win32" else signal.SIGTERM  # type: ignore[attr-defined]
        proc.send_signal(stop)
        _out, err = proc.communicate(timeout=60)
        lines += err.decode("utf-8", "replace").splitlines()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    assert proc.returncode == 0, "".join(lines)
    records = [json.loads(line) for line in lines if line.strip().startswith("{")]
    messages = [r["msg"] for r in records]
    assert any(m.startswith("config: ") for m in messages)
    assert "stopping the hub" in messages and "hub stopped" in messages
    assert all({"ts", "level", "logger", "msg"} <= set(r) for r in records)


# --------------------------------------------------------------------------------------
# The CLI
# --------------------------------------------------------------------------------------


def test_cli_basics(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli(["--version"]) == 0
    assert __version__ in capsys.readouterr().out
    assert cli(["--help"]) == 0
    out = capsys.readouterr().out
    for command in ("run", "check-config", "secrets", "beatport-login", "wanted"):
        assert command in out
    assert cli(["no-such-command"]) == 2
    assert cli(["secrets"]) == 2  # an action is required
    assert cli(["wanted", "--limit", "0"]) == 2


def test_python_dash_m_hub() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "hub", "--version"],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert __version__ in result.stdout


def test_config_errors(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli(["check-config", "--config", str(tmp_path / "missing.toml")]) == 1
    assert "config file not found" in capsys.readouterr().err
    bad = tmp_path / "bad.toml"
    bad.write_text("[server\n", encoding="utf-8")
    assert cli(["wanted", "--config", str(bad)]) == 1
    assert "not valid TOML" in capsys.readouterr().err
    bad.write_text("[edge]\nrestart_initial_s = 9\nrestart_max_s = 1\n", encoding="utf-8")
    assert cli(["secrets", "list", "--config", str(bad)]) == 1
    assert "edge" in capsys.readouterr().err


def test_check_config(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    good = write_config(tmp_path, "[edge]\nenabled = false\n")
    assert cli(["check-config", "--config", str(good)]) == 0
    out = capsys.readouterr().out
    assert "ok      local" in out
    assert "off     beatport: disabled" in out
    assert "bind_ip 127.0.0.1 is an address of this computer" in out
    assert "[edge] enabled = false" in out
    assert out.rstrip().endswith("0 errors, 1 warning")  # allow_clients is empty

    bad = write_config(
        tmp_path,
        "[providers.lcoal]\npaths = []\n"
        "[resolve]\norder = ['local', 'nosuch']\n"
        "[resolvers.ytdlp]\nsocket_timeout_s = 5\n"
        "[edge]\nbinary = 'missing/hub-edge.exe'\n",
    )
    bad_beatport = bad.read_text(encoding="utf-8").replace(
        "[providers.beatport]\nenabled = false\n", "[providers.beatport]\nauth = 'nope'\n"
    )
    bad.write_text(bad_beatport, encoding="utf-8")
    assert cli(["check-config", "--config", str(bad)]) == 1
    out = capsys.readouterr().out
    assert "error   beatport: invalid [providers.beatport]: auth:" in out
    assert "warning [providers.lcoal] matches no installed provider" in out
    assert "error   nosuch: no installed resolver has this id" in out
    assert "warning [resolvers.ytdlp] is not used" in out
    assert "go build" in out
    assert "3 errors" in out


def test_check_config_runs_the_edge_binary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    script = write_fake_edge(tmp_path)
    binary = tmp_path / "hub-edge.exe"
    binary.write_bytes(b"MZ")
    binary.chmod(0o755)
    probed: list[Any] = []
    mode: list[str] = []

    def probe(command: Any, **kwargs: Any) -> tuple[bool, str]:
        probed.append(command)
        return probe_edge_binary(fake_edge_command(script, *mode), **kwargs)

    monkeypatch.setattr(main, "probe_edge_binary", probe)
    config = write_config(tmp_path, f"[edge]\nbinary = '{binary}'\n")
    assert cli(["check-config", "--config", str(config)]) == 0
    assert probed == [[str(binary)]]
    assert "runs (it rejected an empty environment, as expected)" in capsys.readouterr().out
    mode += ["--mode", "exit0"]
    assert cli(["check-config", "--config", str(config)]) == 1
    assert "exited with code 0" in capsys.readouterr().out


def test_secrets_commands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    isolated_environment: list[int],
) -> None:
    config = str(write_config(tmp_path))
    secrets_file = (tmp_path / "data" / "secrets.json").resolve()

    monkeypatch.setattr(sys, "stdin", io.StringIO("dj-name\n"))
    assert cli(["secrets", "set", "beatport.username", "--value-stdin", "--config", config]) == 0
    assert capsys.readouterr().out == f"beatport.username stored in {secrets_file}\n"
    assert json.loads(secrets_file.read_text(encoding="utf-8")) == {"beatport.username": "dj-name"}

    monkeypatch.setattr(main.getpass, "getpass", lambda prompt: "pässword with spaces")
    assert cli(["secrets", "--config", config, "set", "beatport.password"]) == 0
    capsys.readouterr()

    assert cli(["secrets", "get", "beatport.username", "--config", config]) == 0
    assert capsys.readouterr().out == "set (file)\n"
    assert cli(["secrets", "get", "beatport.password", "--show", "--config", config]) == 0
    assert capsys.readouterr().out == "pässword with spaces\n"

    monkeypatch.setenv("SPOTIFY_SP_DC", "cookie-from-env")
    assert cli(["secrets", "get", "spotify.sp_dc", "--config", config]) == 0
    assert capsys.readouterr().out == "set (env)\n"

    assert cli(["secrets", "list", "--config", config]) == 0
    out = capsys.readouterr().out
    lines = out.splitlines()[1:]
    rows = {line.split()[0]: line for line in lines if line.startswith("  ")}
    assert set(rows) == set(main.KNOWN_SECRETS) | set(main.MANAGED_SECRETS)
    assert set(main.KNOWN_SECRETS) == {
        "beatport.username",
        "beatport.password",
        "spotify.client_id",
        "spotify.sp_dc",
        "party.tunnel_token",
    }
    managed = lines.index("Managed by the hub (login):")
    assert lines.index("To set (hub secrets set <name>):") == 0
    for name in main.MANAGED_SECRETS:
        assert lines.index(rows[name]) > managed
    for name in main.KNOWN_SECRETS:
        assert lines.index(rows[name]) < managed
    assert "set (file)" in rows["beatport.username"]
    assert "set (file)" in rows["beatport.password"]
    assert "set (env)" in rows["spotify.sp_dc"]
    assert "not set" in rows["beatport.token"]
    assert "beatportdl.username" not in out
    for value in ("dj-name", "pässword", "cookie-from-env"):
        assert value not in out

    assert cli(["secrets", "delete", "beatport.username", "--config", config]) == 0
    assert "deleted from the file" in capsys.readouterr().out
    assert cli(["secrets", "get", "beatport.username", "--config", config]) == 1
    assert capsys.readouterr().out == "not set\n"
    assert cli(["secrets", "delete", "beatport.username", "--config", config]) == 0
    assert "was not stored" in capsys.readouterr().out
    assert cli(["secrets", "delete", "spotify.sp_dc", "--config", config]) == 0
    assert "SPOTIFY_SP_DC is set" in capsys.readouterr().err

    # Names outside the hub's own are allowed with a note, malformed ones are not.
    monkeypatch.setattr(sys, "stdin", io.StringIO("x\n"))
    assert cli(["secrets", "set", "myplugin.key", "--value-stdin", "--config", config]) == 0
    assert "does not use 'myplugin.key'" in capsys.readouterr().err
    assert cli(["secrets", "list", "--config", config]) == 0
    assert "Other:" + chr(10) + "  myplugin.key" in capsys.readouterr().out
    monkeypatch.setattr(sys, "stdin", io.StringIO("tok" + chr(10)))
    assert cli(["secrets", "set", "beatport.token", "--value-stdin", "--config", config]) == 0
    assert "manages 'beatport.token' itself" in capsys.readouterr().err
    assert cli(["secrets", "get", "nodot", "--config", config]) == 2
    monkeypatch.setattr(sys, "stdin", io.StringIO("\n"))
    assert cli(["secrets", "set", "spotify.totp_secret", "--value-stdin", "--config", config]) == 1
    assert isolated_environment == []  # HUB_SECRETS_KEYRING=0: the keyring was never consulted


def test_secrets_keyring_switches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    isolated_environment: list[int],
) -> None:
    config = str(write_config(tmp_path))
    monkeypatch.delenv(main.KEYRING_ENV)
    assert cli(["secrets", "get", "beatport.token", "--no-keyring", "--config", config]) == 1
    assert isolated_environment == []
    assert cli(["secrets", "get", "beatport.token", "--config", config]) == 1
    assert isolated_environment == [1]  # consulted (and found unusable: the file is used)
    capsys.readouterr()


class FakeKeyring:
    def __init__(self) -> None:
        self.items: dict[tuple[str, str], str] = {}

    def get_password(self, service: str, name: str) -> str | None:
        return self.items.get((service, name))

    def set_password(self, service: str, name: str, value: str) -> None:
        self.items[(service, name)] = value

    def delete_password(self, service: str, name: str) -> None:
        self.items.pop((service, name), None)


def test_secrets_move_to_another_computer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    isolated_environment: list[int],
) -> None:
    """export-to-file on the old computer, copy the data directory, import-to-keyring on the
    new one: same secrets, in the new keyring, and the file is empty again."""
    old, new = FakeKeyring(), FakeKeyring()
    monkeypatch.delenv(main.KEYRING_ENV)
    monkeypatch.setattr("hub.storage.secrets._usable_keyring", lambda: old)
    old.set_password("engine-link-hub", "beatport.username", "dj-name")
    old.set_password("engine-link-hub", "beatport.token", '{"access_token": "t"}')
    old.set_password("engine-link-hub", "spotify.login_pending", "half")
    monkeypatch.setenv("SPOTIFY_CLIENT_ID", "from-env")
    config = str(write_config(tmp_path))
    secrets_file = tmp_path / "data" / "secrets.json"

    assert cli(["secrets", "export-to-file", "--config", config]) == 0
    out, err = capsys.readouterr()
    assert "Copied 2 secret(s)" in out and "dj-name" not in out
    assert "SPOTIFY_CLIENT_ID" in err
    assert json.loads(secrets_file.read_text(encoding="utf-8")) == {
        "beatport.username": "dj-name",
        "beatport.token": '{"access_token": "t"}',
    }
    assert old.get_password("engine-link-hub", "beatport.username") == "dj-name"  # kept

    monkeypatch.delenv("SPOTIFY_CLIENT_ID")
    monkeypatch.setattr("hub.storage.secrets._usable_keyring", lambda: new)
    assert cli(["secrets", "import-to-keyring", "--config", config]) == 0
    assert "Moved 2 secret(s)" in capsys.readouterr().out
    assert new.get_password("engine-link-hub", "beatport.username") == "dj-name"
    assert new.get_password("engine-link-hub", "beatport.token") == '{"access_token": "t"}'
    assert json.loads(secrets_file.read_text(encoding="utf-8")) == {}

    # Without a usable keyring the secrets stay in the file, where the hub reads them.
    secrets_file.write_text('{"beatport.password": "pw"}', encoding="utf-8")
    monkeypatch.setattr("hub.storage.secrets._usable_keyring", lambda: None)
    assert cli(["secrets", "import-to-keyring", "--config", config]) == 1
    assert "stay in" in capsys.readouterr().err
    assert json.loads(secrets_file.read_text(encoding="utf-8")) == {"beatport.password": "pw"}


async def seed_wanted(db_path: Path) -> None:
    db = Database(db_path)
    await db.open()
    clock = SystemClock()
    try:
        await Catalog(db, clock).put_many(
            [
                Track(
                    provider="beatport",
                    key="123",
                    title="Shine On",
                    artists=["Artist A", "Artist B"],
                    mix="Extended Mix",
                )
            ]
        )
        wanted = WantedList(db, clock)
        await wanted.add("beatport:123", context="history/shine on")
        await wanted.set_status("beatport:123", "failed", "no resolver could find it")
        await asyncio.sleep(0.05)  # a later last_requested_at
        await wanted.add("youtube:dQw4w9WgXcQ", context=None)
    finally:
        await db.close()


def test_wanted_command(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = str(write_config(tmp_path))
    assert cli(["wanted", "--config", config]) == 0
    assert "Wanted is empty (no database" in capsys.readouterr().out
    asyncio.run(seed_wanted(tmp_path / "data" / main.DB_FILENAME))
    assert cli(["wanted", "--config", config]) == 0
    out = capsys.readouterr().out
    assert "Wanted: 2 of 2" in out
    assert "Artist A, Artist B - Shine On (Extended Mix)  [beatport:123]" in out
    assert "note: no resolver could find it" in out
    assert "from: history/shine on" in out
    assert "youtube:dQw4w9WgXcQ" in out
    lines = out.splitlines()
    youtube = next(i for i, line in enumerate(lines) if "youtube:" in line)
    beatport = next(i for i, line in enumerate(lines) if "beatport:123" in line)
    assert youtube < beatport  # most recently requested first
    assert lines[beatport].split()[0] == "failed"
    assert lines[youtube].split()[0] == "wanted"
    assert cli(["wanted", "--config", config, "--limit", "1"]) == 0
    assert "Wanted: 1 of 2" in capsys.readouterr().out


def test_beatport_login_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    config = str(write_config(tmp_path))
    seen: list[tuple[str | None, str | None, str | None]] = []
    fail: list[Exception] = []

    async def fake_login(
        secrets: Any,
        http: Any,
        *,
        username: str | None = None,
        password: str | None = None,
        pasted_json: str | None = None,
    ) -> str:
        seen.append((username, password, pasted_json))
        if fail:
            raise fail[0]
        await secrets.set("token", '{"access_token": "x"}')  # lands as beatport.token
        return "Logged in to Beatport."

    monkeypatch.setattr("hub.providers.beatport.auth.interactive_login", fake_login)

    monkeypatch.setattr(sys, "stdin", io.StringIO("pw\n"))
    assert cli(["beatport-login", "--config", config, "--username", "dj", "--password-stdin"]) == 0
    assert seen[-1] == ("dj", "pw", None)
    assert capsys.readouterr().out == "Logged in to Beatport.\n"
    stored = json.loads((tmp_path / "data" / "secrets.json").read_text(encoding="utf-8"))
    assert "beatport.token" in stored

    monkeypatch.setattr(sys, "stdin", io.StringIO('{"access_token": "abc"}\n'))
    assert cli(["beatport-login", "--config", config, "--paste-token"]) == 0
    assert seen[-1] == (None, None, '{"access_token": "abc"}\n')

    monkeypatch.setattr(sys, "stdin", io.StringIO(""))  # not a terminal: the stored login
    assert cli(["beatport-login", "--config", config]) == 0
    assert seen[-1] == (None, None, None)

    assert cli(["beatport-login", "--config", config, "--paste-token"]) == 1
    assert "nothing was pasted" in capsys.readouterr().err

    fail.append(AuthExpired("Beatport rejected the username or password"))
    monkeypatch.setattr(sys, "stdin", io.StringIO("pw\n"))
    assert cli(["beatport-login", "--config", config, "--password-stdin"]) == 1
    assert "Beatport login failed: Beatport rejected" in capsys.readouterr().err
    assert cli(["beatport-login", "--paste-token", "--password-stdin"]) == 2


# --------------------------------------------------------------------------------------
# The real hub-edge (needs Go)
# --------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def real_edge(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    go = shutil.which("go")
    if go is None:
        pytest.skip("go is not installed")
    out = tmp_path_factory.mktemp("edge-build") / (
        "hub-edge.exe" if sys.platform == "win32" else "hub-edge"
    )
    result = subprocess.run(
        [go, "build", "-o", str(out), "./cmd/hub-edge"],
        cwd=REPO_ROOT / "edge",
        capture_output=True,
        text=True,
        timeout=900,
        check=False,
    )
    if result.returncode != 0:
        pytest.skip(f"go build failed: {result.stderr[-2000:]}")
    yield out


async def test_real_edge(tmp_path: Path, real_edge: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)

    async def check(handle: HubHandle) -> dict[str, int]:
        ports = handle.edge_ports
        assert ports is not None
        assert ports["discovery"] == -1
        assert ports["grpc"] not in (0, 50010) and ports["http"] not in (0, 50020)
        async with httpx.AsyncClient(trust_env=False, timeout=10) as client:
            ping = await client.get(f"http://127.0.0.1:{ports['http']}/ping")
        assert ping.status_code == 200
        return ports

    await run_until_ready(hub_config(tmp_path), check, edge_binary=real_edge, edge_ports=(0, 0, -1))
    messages = [r.getMessage() for r in caplog.records if r.name == "hub.edge"]
    assert "serving players" in messages
    assert "stdin closed; shutting down" in messages


def test_check_config_with_the_real_edge(
    tmp_path: Path, real_edge: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = write_config(tmp_path, f"[edge]\nbinary = '{real_edge}'\n")
    assert cli(["check-config", "--config", str(config)]) == 0
    assert "runs (it rejected an empty environment, as expected)" in capsys.readouterr().out


# -- Spotify login, tools ---------------------------------------------------------------

SPOTIFY_CLIENT_ID = "0123456789abcdef0123456789abcdef"


def test_spotify_login_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from hub.providers.spotify.auth import LoginError

    path = write_config(tmp_path)
    # The section is read for the login settings even while the provider is disabled.
    path.write_text(
        path.read_text(encoding="utf-8").replace(
            "[providers.spotify]\nenabled = false\n",
            f"[providers.spotify]\nenabled = false\nclient_id = '{SPOTIFY_CLIENT_ID}'\n"
            "redirect_uri = 'http://127.0.0.1:9999/cb'\n",
        ),
        encoding="utf-8",
    )
    config = str(path)
    seen: list[dict[str, Any]] = []
    fail: list[Exception] = []

    async def fake_login(secrets: Any, **kwargs: Any) -> str:
        seen.append(kwargs)
        if fail:
            raise fail.pop()
        await secrets.set("token", '{"access_token": "x"}')  # lands as spotify.token
        return "Logged in to Spotify."

    monkeypatch.setattr("hub.providers.spotify.interactive_login", fake_login)

    assert cli(["spotify-login", "--config", config]) == 0
    assert capsys.readouterr().out == "Logged in to Spotify.\n"
    assert seen[-1]["client_id"] == SPOTIFY_CLIENT_ID
    assert seen[-1]["redirect_uri"] == "http://127.0.0.1:9999/cb"
    assert seen[-1]["open_browser"] is True
    assert seen[-1]["paste_url"] is None
    assert "user-library-read" in seen[-1]["scopes"]
    stored = json.loads((tmp_path / "data" / "secrets.json").read_text(encoding="utf-8"))
    assert "spotify.token" in stored

    other = "f" * 32
    args = ["spotify-login", "--config", config, "--no-browser", "--client-id", other]
    assert cli(args) == 0
    assert seen[-1]["client_id"] == other
    assert seen[-1]["open_browser"] is False
    url = "http://127.0.0.1:9999/cb?code=c&state=s"
    assert cli(["spotify-login", "--config", config, "--paste-url", url]) == 0
    assert seen[-1]["paste_url"] == url
    capsys.readouterr()

    fail.append(LoginError("the state does not match"))
    assert cli(["spotify-login", "--config", config]) == 1
    assert "hub: Spotify login failed: the state does not match" in capsys.readouterr().err
    fail.append(OSError("disk full"))
    assert cli(["spotify-login", "--config", config]) == 1
    assert "could not store the Spotify login" in capsys.readouterr().err

    assert cli(["spotify-logout", "--config", config]) == 0
    assert "Logged out of Spotify" in capsys.readouterr().out
    stored = json.loads((tmp_path / "data" / "secrets.json").read_text(encoding="utf-8"))
    assert "spotify.token" not in stored
    assert cli(["spotify-logout", "--config", config]) == 0
    assert "nothing to remove" in capsys.readouterr().out


def test_secrets_list_names_the_spotify_secrets(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli(["secrets", "list", "--config", str(write_config(tmp_path))]) == 0
    out = capsys.readouterr().out
    for name in ("spotify.client_id", "spotify.token", "spotify.sp_dc", "beatport.username"):
        assert name in out


def test_tools_section_and_resolver_needs(tmp_path: Path) -> None:
    path = tmp_path / "conf" / "config.toml"
    path.parent.mkdir()
    path.write_text(
        "[tools]\ndir = 'tools'\nauto_download = false\n"
        "[tools.ffmpeg]\npath = 'bin/ffmpeg'\n"
        "[tools.deno]\nenabled = false\n",
        encoding="utf-8",
    )
    config = load_config(path)
    assert config.tools.dir == (path.parent / "tools").resolve()
    assert config.tools.ffmpeg.path == (path.parent / "bin" / "ffmpeg").resolve()
    assert config.tools.deno.enabled is False
    assert config.tools.auto_download is False
    path.write_text("[tools]\nnosuch = 1\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_config(path)

    assert main.tools_for_resolvers(HubConfig()) == []
    ytmatch = HubConfig.model_validate({"resolve": {"order": ["local", "ytmatch"]}})
    assert main.tools_for_resolvers(ytmatch) == ["ffmpeg", "deno"]
    bpdl = HubConfig.model_validate({"resolve": {"order": ["beatportdl"]}})
    assert main.tools_for_resolvers(bpdl) == ["beatportdl"]
    hls = HubConfig.model_validate(
        {
            "resolve": {"order": ["beatportdl"]},
            "resolvers": {"beatportdl": {"quality": "medium-hls"}},
        }
    )
    assert main.tools_for_resolvers(hls) == ["ffmpeg", "beatportdl"]
    assert main.tools_dir(HubConfig(), tmp_path) == tmp_path / "tools"


class FakeToolManager:
    """Stands in for ToolManager: no downloads, and a gate the test opens."""

    instances: ClassVar[list[FakeToolManager]] = []

    def __init__(self, base_dir: Path, *, settings: Any, log: Any = None, **_: Any) -> None:
        self.base_dir = base_dir
        self.settings = settings
        self.names = ("ffmpeg", "deno", "beatportdl")
        self.dirs: list[Path] = [base_dir / "ffmpeg" / "old"]
        self.gate = asyncio.Event()
        self.ensured: list[list[str]] = []
        self.closed = False
        FakeToolManager.instances.append(self)

    def bin_dirs(self) -> list[Path]:
        return list(self.dirs)

    async def ensure_all(self, names: Any = None) -> dict[str, Path | None]:
        self.ensured.append(list(names))
        await self.gate.wait()
        self.dirs.insert(0, self.base_dir / "deno" / "new")
        return {n: (self.base_dir / n if n == "deno" else None) for n in names}

    def status(self) -> list[dict[str, Any]]:
        def row(name: str, source: str, version: str | None, path: str | None) -> dict[str, Any]:
            return {
                "name": name,
                "version": version,
                "path": path,
                "source": source,
                "enabled": True,
                "note": "downloaded on demand" if source == "missing" else None,
            }

        return [
            row("ffmpeg", "managed", "7", "/x/ffmpeg"),
            row("deno", "missing", None, None),
            row("beatportdl", "missing", None, None),
        ]

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture
def fake_tools(monkeypatch: pytest.MonkeyPatch) -> list[FakeToolManager]:
    FakeToolManager.instances = []
    monkeypatch.setattr(main, "ToolManager", FakeToolManager)
    monkeypatch.setenv("PATH", os.environ.get("PATH", ""))  # restored after the test
    return FakeToolManager.instances


async def test_run_hub_never_waits_for_tool_downloads(
    tmp_path: Path, fake_tools: list[FakeToolManager]
) -> None:
    config = hub_config(tmp_path, resolve={"order": ["local", "ytdlp"]})
    tools_dir = tmp_path / "data" / "tools"

    def first_on_path() -> str:
        return os.environ["PATH"].split(os.pathsep)[0]

    async def check(handle: HubHandle) -> None:
        tools = fake_tools[-1]
        assert tools.base_dir == tools_dir
        # Installed tools are on PATH before the resolvers start; the download runs on.
        assert first_on_path() == str(tools_dir / "ffmpeg" / "old")
        await eventually(lambda: tools.ensured == [["ffmpeg", "deno"]])
        tools.gate.set()
        await eventually(lambda: first_on_path() == str(tools_dir / "deno" / "new"))

    await run_until_ready(config, check, edge=False)
    assert fake_tools[-1].closed


async def test_a_hanging_tool_download_does_not_block_shutdown(
    tmp_path: Path, fake_tools: list[FakeToolManager]
) -> None:
    config = hub_config(tmp_path, resolve={"order": ["local", "beatportdl"]})

    async def check(handle: HubHandle) -> None:
        await eventually(lambda: fake_tools[-1].ensured == [["beatportdl"]])

    await asyncio.wait_for(run_until_ready(config, check, edge=False), 30)
    assert fake_tools[-1].closed

    off = hub_config(tmp_path / "off", resolve={"order": ["ytdlp"]}, tools={"auto_download": False})

    async def nothing(handle: HubHandle) -> None:
        await asyncio.sleep(0)

    await run_until_ready(off, nothing, edge=False)
    assert fake_tools[-1].ensured == []


def test_tools_command(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fake_tools: list[FakeToolManager],
) -> None:
    seen: list[tuple[str, list[str], bool]] = []

    async def fake_command(manager: Any, action: str, names: Any, *, force: bool = False) -> int:
        seen.append((action, list(names), force))
        return 1 if "beatportdl" in names else 0

    monkeypatch.setattr("hub.tools.cli.tools_command", fake_command)
    config = str(write_config(tmp_path))
    assert cli(["tools", "status", "--config", config]) == 0
    assert cli(["tools", "install", "ffmpeg", "--force", "--config", config]) == 0
    assert cli(["tools", "update", "beatportdl", "--config", config]) == 1
    assert seen == [
        ("status", [], False),
        ("install", ["ffmpeg"], True),
        ("update", ["beatportdl"], False),
    ]
    assert all(m.closed for m in fake_tools)
    assert fake_tools[0].base_dir == tmp_path / "data" / "tools"
    assert cli(["tools", "install", "nosuch", "--config", config]) == 2
    assert "unknown tool" in capsys.readouterr().err


def test_check_config_reports_tools_without_downloading(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fake_tools: list[FakeToolManager]
) -> None:
    config = write_config(
        tmp_path, "[edge]\nenabled = false\n[resolve]\norder = ['local', 'ytdlp']\n"
    )
    assert cli(["check-config", "--config", str(config)]) == 0
    out = capsys.readouterr().out
    assert "ok      ffmpeg 7: managed, /x/ffmpeg" in out
    assert "warning deno: not installed yet; hub run downloads it" in out
    assert "off     beatportdl: not installed; no resolver in resolve.order needs it" in out
    assert fake_tools[-1].ensured == []
