"""The whole hub in one test: run_hub with the real hub-edge, driven by hub-probe.

``hub-probe`` (``edge/cmd/hub-probe``) is a player emulator on enginedj-eaas's client
package: it speaks EAAS to the edge exactly as an Engine OS player does and prints a
JSON report. Both Go binaries are built once per test session into a temporary
directory; without Go the stack tests are skipped.

``run_stack`` starts ``run_hub`` in this event loop with the real edge on free loopback
ports and no discovery (``edge_ports=(0, 0, -1)``: never 50010, 50020 or 11224), a
temporary data directory and a temporary music folder of tagged copies of the committed
tones. Next to Local it injects fake remote providers through ``provider_factories``:

- ``disco`` ("[DS]"): a discovery source with search and browse: Charts/Top 60,
  Charts/Big 500 and Acquire (tracks only the fake resolver can acquire);
- ``slow`` ("[SL]"): searches answer at once, or late (``Controls.late_delay_s``, past
  the edge's 4 s search budget) or never, per query (``Controls.slow``);
- ``expired`` ("[EX]"): every call raises ``AuthExpired``;

and a fake acquiring resolver (``acquire``) through ``resolver_factories``, which "downloads"
the committed tone.mp3 into the audio cache for ``disco:acq-*`` tracks. ``Controls``
switches the fakes at run time (``offline``: every remote call fails).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest

import hub.main as main
from hub.config import HubConfig
from hub.core.models import (
    Capability,
    Node,
    NodePage,
    PageRequest,
    SearchPage,
    SearchQuery,
    Track,
)
from hub.main import HubHandle, run_hub
from hub.providers.base import (
    AuthExpired,
    BaseProvider,
    NotFound,
    ProviderContext,
    ProviderUnavailable,
)
from hub.providers.local import LocalProvider
from hub.resolve.audio_cache import AudioCacheResolver
from hub.resolve.base import BaseResolver, NotAcquirable, StreamHint
from hub.resolve.local import LocalResolver
from hub.storage.secrets import env_var_name
from tests.conftest import AUDIO_FIXTURES
from tests.test_local_tags import copy_tone, tag_file

REPO_ROOT = Path(__file__).resolve().parent.parent
EXE = ".exe" if sys.platform == "win32" else ""
GO_BUILD_TIMEOUT_S = 900
# Engine OS gives every call 5 s; the probe uses the same deadline.
PLAYER_DEADLINE_S = 5.0
LOCAL_TRACKS = 36  # Crate A: 30, Crate B: 6
ACQUIRE_SOURCE = AUDIO_FIXTURES / "tone.mp3"
# "disco:acq-2" (the stream-on-load drill) is an AAC source, delivered as an M4A.
ACQUIRE_AAC_KEY = "acq-2"
ACQUIRE_AAC_SOURCE = AUDIO_FIXTURES / "tone.m4a"
TOP_LEVEL = ("Search History", "Wanted", "Local", "Disco", "Expired", "Slow")

# --------------------------------------------------------------------------------------
# Building the Go binaries
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Binaries:
    edge: Path
    probe: Path


_built: dict[str, Binaries | str] = {}


def build_binaries(tmp_path_factory: pytest.TempPathFactory) -> Binaries:
    """hub-edge and hub-probe, built once per session (``pytest.skip`` without Go or
    when the build fails)."""
    cached = _built.get("binaries")
    if isinstance(cached, Binaries):
        return cached
    if isinstance(cached, str):
        pytest.skip(cached)
    go = shutil.which("go")
    if go is None:
        _built["binaries"] = "go is not installed: the stack tests need it"
        pytest.skip(str(_built["binaries"]))
    out = tmp_path_factory.mktemp("stack-bin")
    binaries = Binaries(edge=out / f"hub-edge{EXE}", probe=out / f"hub-probe{EXE}")
    for target, package in ((binaries.edge, "./cmd/hub-edge"), (binaries.probe, "./cmd/hub-probe")):
        try:
            result = subprocess.run(
                [go, "build", "-o", str(target), package],
                cwd=REPO_ROOT / "edge",
                capture_output=True,
                text=True,
                timeout=GO_BUILD_TIMEOUT_S,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            _built["binaries"] = f"go build {package} failed: {exc}"
            pytest.skip(str(_built["binaries"]))
        if result.returncode != 0:
            _built["binaries"] = f"go build {package} failed: {result.stderr[-2000:]}"
            pytest.skip(str(_built["binaries"]))
    _built["binaries"] = binaries
    return binaries


@pytest.fixture(autouse=True)
def stack_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """No OS keyring, no config or secrets from the developer's shell."""
    monkeypatch.setenv(main.KEYRING_ENV, "0")
    monkeypatch.delenv("HUB_CONFIG", raising=False)
    for name in main.HUB_SECRETS:
        monkeypatch.delenv(env_var_name(name), raising=False)
    monkeypatch.setattr("hub.storage.secrets._usable_keyring", lambda: None)


# --------------------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------------------


@dataclass
class Controls:
    """Switches the fakes read on every call; tests flip them while the hub runs."""

    offline: bool = False  # every remote provider call raises ProviderUnavailable
    # Normalized query -> "late" or "hang" for the slow provider; others answer at once.
    slow: dict[str, str] = field(default_factory=dict)
    slow_default: str | None = None
    late_delay_s: float = 6.0  # past the edge's 4 s search budget
    disco_latency_s: tuple[float, float] = (0.0, 0.0)  # uniform per call
    acquire_delay_s: float = 0.3
    acquired: list[str] = field(default_factory=list)  # refs the fake resolver stored
    calls: dict[str, int] = field(default_factory=dict)  # "<provider>.<op>" -> count

    def count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1


def disco_track(key: str) -> Track | None:
    """The disco provider's catalog: d-001..d-500 and acq-1..acq-3."""
    if key.startswith("acq-") and key[4:] in ("1", "2", "3"):
        n = int(key[4:])
        return Track(
            provider="disco",
            key=key,
            title=f"Acquire Tone {n}",
            artists=["Acquire Artist"],
            genre="Disco House",
            bpm=124.0,
            duration_ms=2000,
            extras={"stack": True},
        )
    if re.fullmatch(r"d-\d{3}", key) and 1 <= int(key[2:]) <= 500:
        n = int(key[2:])
        return Track(
            provider="disco",
            key=key,
            title=f"Disco Tone {n:03d}",
            artists=[f"Disco Artist {n % 7}"],
            album="Disco Charts",
            genre="Disco House",
            bpm=float(118 + n % 10),
            key_camelot=f"{1 + n % 12}{'A' if n % 2 else 'B'}",
            duration_ms=180_000 + n * 1000,
        )
    return None


DISCO_LISTS: dict[str, tuple[str, list[str]]] = {
    "top60": ("Top 60", [f"d-{n:03d}" for n in range(1, 61)]),
    "big500": ("Big 500", [f"d-{n:03d}" for n in range(1, 501)]),
    "acquire": ("Acquire", ["acq-1", "acq-2", "acq-3"]),
}
DISCO_SEARCHABLE = [f"acq-{n}" for n in (1, 2, 3)] + [f"d-{n:03d}" for n in range(1, 501)]
# One page, as a search API returns it. Local (36) + Disco + Slow (3) stay under
# search.max_results (60): late results ranked past it would be cut from the list.
DISCO_SEARCH_PAGE = 10


def _words(track: Track) -> str:
    return " ".join([track.title, *track.artists]).casefold()


class DiscoProvider(BaseProvider):
    """A tagged discovery source with search and browse (and lookup)."""

    id = "disco"
    title = "Disco"
    tag = "DS"
    capabilities = frozenset({Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP})

    def __init__(self, controls: Controls) -> None:
        super().__init__()
        self._controls = controls

    async def _call(self, op: str) -> None:
        self._controls.count(f"disco.{op}")
        low, high = self._controls.disco_latency_s
        if high > 0:
            await asyncio.sleep(random.uniform(low, high))
        if self._controls.offline:
            raise ProviderUnavailable("offline")

    async def search(self, q: SearchQuery) -> SearchPage:
        await self._call("search")
        words = q.normalized.split()
        found: list[Track] = []
        for key in DISCO_SEARCHABLE:
            track = disco_track(key)
            if track is not None and words and all(w in _words(track) for w in words):
                found.append(track)
                if len(found) >= min(q.limit, DISCO_SEARCH_PAGE):
                    break
        return SearchPage(tracks=found)

    async def browse_roots(self) -> list[Node]:
        await self._call("browse_roots")
        return [
            Node(provider="disco", key="charts", title="Charts", kind="folder", has_children=True),
            Node(provider="disco", key="acquire", title="Acquire", kind="playlist", track_count=3),
        ]

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        await self._call("browse")
        if node_key == "charts":
            return NodePage(
                nodes=[
                    Node(
                        provider="disco",
                        key=k,
                        title=DISCO_LISTS[k][0],
                        kind="playlist",
                        track_count=len(DISCO_LISTS[k][1]),
                    )
                    for k in ("top60", "big500")
                ]
            )
        if node_key not in DISCO_LISTS:
            raise NotFound(node_key)
        keys = DISCO_LISTS[node_key][1]
        chunk = keys[page.offset : page.offset + page.limit]
        tracks = [t for t in map(disco_track, chunk) if t is not None]
        end = page.offset + len(chunk)
        return NodePage(
            tracks=tracks, total_tracks=len(keys), next_offset=end if end < len(keys) else None
        )

    async def lookup(self, track_key: str) -> Track | None:
        await self._call("lookup")
        return disco_track(track_key)


class SlowProvider(BaseProvider):
    """Searches that answer at once, late, or never (until the registry gives up)."""

    id = "slow"
    title = "Slow"
    tag = "SL"
    capabilities = frozenset({Capability.SEARCH})

    def __init__(self, controls: Controls) -> None:
        super().__init__()
        self._controls = controls

    async def search(self, q: SearchQuery) -> SearchPage:
        controls = self._controls
        controls.count("slow.search")
        if controls.offline:
            raise ProviderUnavailable("offline")
        mode = controls.slow.get(q.normalized, controls.slow_default)
        if mode == "hang":
            await asyncio.Event().wait()  # cancelled by the registry's call timeout
        if mode != "late":
            return SearchPage()
        await asyncio.sleep(controls.late_delay_s)
        slug = re.sub(r"[^a-z0-9]+", "-", q.normalized) or "q"
        return SearchPage(
            tracks=[
                Track(
                    provider="slow",
                    key=f"{slug}-{n}",
                    title=f"Late Tone {n}",
                    artists=["Slow Artist"],
                    duration_ms=200_000 + n,
                )
                for n in (1, 2, 3)
            ]
        )


class ExpiredProvider(BaseProvider):
    """Credentials gone: every call raises AuthExpired."""

    id = "expired"
    title = "Expired"
    tag = "EX"
    capabilities = frozenset({Capability.SEARCH, Capability.BROWSE})

    def __init__(self, controls: Controls) -> None:
        super().__init__()
        self._controls = controls

    async def search(self, q: SearchQuery) -> SearchPage:
        self._controls.count("expired.search")
        raise AuthExpired("the token expired")

    async def browse_roots(self) -> list[Node]:
        self._controls.count("expired.browse_roots")
        raise AuthExpired("the token expired")

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        raise AuthExpired("the token expired")


class ScannedLocalProvider(LocalProvider):
    """Local, ready once its first scan is done (a list made during that scan would stay
    cached empty for a minute)."""

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        await self.wait_scanned(timeout=15)


class FakeAcquirer(BaseResolver):
    """An acquiring resolver: ``prepare`` "downloads" tone.mp3 for ``disco:acq-*``
    tracks into the audio cache, which the ``cache`` resolver then serves; ``acq-2`` is an
    AAC source (tone.m4a, and its stream hint says so)."""

    id = "acquire"

    def __init__(self, controls: Controls) -> None:
        super().__init__()
        self._controls = controls

    def handles(self, track: Track) -> bool:
        return track.provider == "disco" and track.key.startswith("acq-")

    def stream_hint(self, track: Track) -> StreamHint | None:
        return StreamHint("aac", 128.0) if track.key == ACQUIRE_AAC_KEY else None

    async def prepare(self, track: Track) -> None:
        cache = self.ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        await asyncio.sleep(self._controls.acquire_delay_s)
        aac = track.key == ACQUIRE_AAC_KEY
        src, ext = (ACQUIRE_AAC_SOURCE, "m4a") if aac else (ACQUIRE_SOURCE, "mp3")
        work = cache.work_dir() / f"{uuid.uuid4().hex}.{ext}"
        await asyncio.to_thread(shutil.copyfile, src, work)
        await cache.store(track.ref, work, ext=ext, source=f"fake:{track.key}", via=self.id)
        self._controls.acquired.append(track.ref)


# --------------------------------------------------------------------------------------
# The music folder and the config
# --------------------------------------------------------------------------------------

_EXTS = ("mp3", "flac", "m4a", "ogg", "wav", "aiff")


def make_music(root: Path) -> Path:
    """``root/music``: Crate A (30 tracks, House) and Crate B (6, Techno), tagged copies
    of the committed tones. Kept when it exists (a restart reuses it)."""
    music = root / "music"
    if music.is_dir():
        return music
    for n in range(1, LOCAL_TRACKS + 1):
        crate = "Crate A" if n <= 30 else "Crate B"
        ext = _EXTS[n % len(_EXTS)]
        path = copy_tone(ext, music / crate / f"local-{n:02d}.{ext}")
        tag_file(
            path,
            title=f"Local Tone {n:02d}",
            artists=["Stack Artist"],
            album="Stack Album",
            genre="House" if n <= 30 else "Techno",
            bpm=str(120 + n % 10),
            key=f"{1 + n % 12}A",
            date="2026-01-01",
        )
    return music


def music_hashes(music: Path) -> dict[str, str]:
    """sha256 -> file name of every file in the music folder."""
    return {
        hashlib.sha256(p.read_bytes()).hexdigest(): p.name
        for p in sorted(music.rglob("*"))
        if p.is_file()
    }


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stack_config(root: Path, music: Path, **sections: Any) -> HubConfig:
    data: dict[str, Any] = {
        "server": {
            "data_dir": str(root / "data"),
            "bind_ip": "127.0.0.1",
            "display_name": "Stack Hub",
        },
        "providers": {
            "local": {"paths": [str(music)], "rescan_interval_s": 0},
            # The slow provider's late answers must outlive the edge's search budget.
            "slow": {"timeout_s": 12},
        },
        "resolve": {
            "order": ["local", "cache", "acquire"],
            "prepare_workers": 1,
            "retry_base_s": 1,
        },
        "logging": {"json_logs": True, "level": "INFO"},
        # hub-probe finds discovered rows by their tag in the title ("[DS] Disco Tone").
        "display": {"tag_field": "title"},
        "edge": {
            "ready_timeout_s": 20,
            "restart_initial_s": 0.05,
            "restart_max_s": 0.5,
            "stop_timeout_s": 5,
        },
    }
    for name, values in sections.items():
        data.setdefault(name, {}).update(values)
    return HubConfig.model_validate(data)


# --------------------------------------------------------------------------------------
# The running stack
# --------------------------------------------------------------------------------------


@dataclass
class ProbeRun:
    argv: list[str]
    returncode: int
    report: dict[str, Any]
    stdout: str
    stderr: str
    elapsed_s: float

    @property
    def ok(self) -> bool:
        return self.returncode == 0 and bool(self.report.get("ok"))

    def check(self, name: str) -> dict[str, Any]:
        for check in self.report.get("checks", []):
            if check["name"] == name:
                return check
        raise KeyError(f"no check {name!r} in {self.summary()}")

    def summary(self) -> str:
        lines = [f"exit {self.returncode} after {self.elapsed_s:.2f} s: {' '.join(self.argv[1:])}"]
        for check in self.report.get("checks", []):
            state = "skip" if check.get("skipped") else ("ok" if check["ok"] else "FAIL")
            lines.append(
                f"  {state:<4} {check['name']:<12} {check['ms']:>9.1f} ms  {check.get('detail', '')}"
            )
        if not self.report:
            lines.append(f"  stdout: {self.stdout[-2000:]}")
        if self.stderr.strip():
            lines.append(f"  stderr: {self.stderr[-2000:]}")
        return "\n".join(lines)


def tree_paths(nodes: list[dict[str, Any]], prefix: str = "") -> dict[str, str]:
    """``"/Title/Path" -> id`` of every playlist in a probe ``library`` report."""
    out: dict[str, str] = {}
    for node in nodes:
        path = f"{prefix}/{node['title']}"
        out[path] = node["id"]
        out.update(tree_paths(node.get("children", []), path))
    return out


def find_node(nodes: list[dict[str, Any]], path: str) -> dict[str, Any] | None:
    for node in nodes:
        title, _, rest = path.strip("/").partition("/")
        if node["title"] == title:
            return node if not rest else find_node(node.get("children", []), rest)
    return None


class Stack:
    def __init__(
        self,
        handle: HubHandle,
        binaries: Binaries,
        controls: Controls,
        music: Path,
    ) -> None:
        self.handle = handle
        self.binaries = binaries
        self.controls = controls
        self.music = music

    @property
    def ports(self) -> dict[str, int]:
        edge = self.handle.edge
        ports = edge.ports if edge is not None else None
        if ports is None:
            raise AssertionError("hub-edge is not ready")
        return ports

    async def wait_edge(self, *, other_than: int | None = None, timeout: float = 30) -> int:
        """Wait until hub-edge is ready (another process than ``other_than``); its pid."""
        edge = self.handle.edge
        assert edge is not None
        deadline = time.monotonic() + timeout
        while True:
            pid = edge.pid
            if pid is not None and pid != other_than and edge.ports is not None:
                return pid
            if time.monotonic() > deadline:
                raise AssertionError(f"hub-edge not ready again within {timeout} s")
            await asyncio.sleep(0.05)

    async def probe(self, *args: str, timeout: float = 120) -> ProbeRun:
        """Run hub-probe against the edge as it runs now. Async, so the hub (in this
        event loop) keeps serving while the probe waits for it."""
        ports = self.ports
        argv = [
            str(self.binaries.probe),
            "-grpc",
            f"127.0.0.1:{ports['grpc']}",
            "-http",
            f"127.0.0.1:{ports['http']}",
            "-json",
            *args,
        ]
        started = time.monotonic()
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise AssertionError(f"hub-probe did not finish within {timeout} s: {argv}") from None
        stdout = out.decode("utf-8", "replace")
        try:
            report = json.loads(stdout)
        except ValueError:
            report = {}
        assert proc.returncode is not None
        return ProbeRun(
            argv,
            proc.returncode,
            report,
            stdout,
            err.decode("utf-8", "replace"),
            time.monotonic() - started,
        )

    async def bridge(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """A call on the core's bridge, as the edge makes it (diagnostics)."""
        headers = {"Authorization": f"Bearer {self.handle.bridge_token}", "X-Hub-Budget-Ms": "4000"}
        async with httpx.AsyncClient(
            base_url=self.handle.bridge_url + "/bridge/v1", trust_env=False, timeout=10
        ) as client:
            return await client.request(method, path, headers=headers, **kwargs)


def factories(controls: Controls) -> tuple[dict[str, Any], dict[str, Any]]:
    providers = {
        "local": ScannedLocalProvider,
        "disco": functools.partial(DiscoProvider, controls),
        "slow": functools.partial(SlowProvider, controls),
        "expired": functools.partial(ExpiredProvider, controls),
    }
    resolvers = {
        "local": LocalResolver,
        "cache": AudioCacheResolver,
        "acquire": functools.partial(FakeAcquirer, controls),
    }
    return providers, resolvers


async def _warm(handle: HubHandle, timeout: float = 30) -> None:
    """Until the edge is ready and the Local and Disco subtrees are built."""
    trees = handle.core.trees
    deadline = time.monotonic() + timeout
    while trees.subtree("local") is None or trees.subtree("disco") is None:
        if time.monotonic() > deadline:
            raise AssertionError("the provider trees were not built in time")
        await asyncio.sleep(0.05)
    with contextlib.suppress(TimeoutError):
        await trees.wait_idle(timeout=10)
    await handle.core.library_tree(None)


@contextlib.asynccontextmanager
async def run_stack(
    binaries: Binaries,
    root: Path,
    *,
    controls: Controls | None = None,
    sections: Mapping[str, Mapping[str, Any]] | None = None,
) -> AsyncIterator[Stack]:
    """The hub with the real edge on ``root`` (data and music under it), until the
    block ends. Starting again on the same ``root`` reuses data and music."""
    controls = controls or Controls()
    music = make_music(root)
    config = stack_config(root, music, **{k: dict(v) for k, v in (sections or {}).items()})
    providers, resolvers = factories(controls)
    stop = asyncio.Event()
    ready: asyncio.Future[HubHandle] = asyncio.get_running_loop().create_future()

    def on_ready(handle: HubHandle) -> None:
        ready.set_result(handle)

    task = asyncio.ensure_future(
        run_hub(
            config,
            provider_factories=providers,
            resolver_factories=resolvers,
            edge_binary=binaries.edge,
            edge_ports=(0, 0, -1),
            stop_event=stop,
            ready=on_ready,
        )
    )
    try:
        waiters: set[asyncio.Future[Any]] = {ready, task}
        done, _ = await asyncio.wait(waiters, timeout=90, return_when=asyncio.FIRST_COMPLETED)
        if ready not in done:
            if task.done():
                task.result()  # raises what stopped it
            raise AssertionError("run_hub did not get ready within 90 s")
        handle = ready.result()
        assert handle.edge_ports is not None, "hub-edge did not get ready"
        ports = handle.edge_ports
        assert ports["discovery"] == -1 and 0 not in (ports["grpc"], ports["http"])
        assert ports["grpc"] != 50010 and ports["http"] != 50020
        await _warm(handle)
        yield Stack(handle, binaries, controls, music)
    finally:
        stop.set()
        try:
            await asyncio.wait_for(task, timeout=90)
        except TimeoutError:
            task.cancel()
            raise


def kill_process(pid: int) -> None:
    """Kill ``pid`` hard, as a crash would end it."""
    if sys.platform == "win32":
        os.kill(pid, signal.SIGTERM)  # TerminateProcess: no handler runs
    else:
        os.kill(pid, getattr(signal, "SIGKILL", 9))


def report_timings(title: str, rows: list[tuple[str, float]]) -> None:
    """Print timings (shown with ``pytest -s`` or in the captured output of a failure)."""
    print(f"\n[timings] {title}")
    for label, value in rows:
        print(f"  {label:<40} {value:>9.1f} ms")


def first_row(rows: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
    for row in rows:
        if row["title"].startswith(prefix):
            return row
    raise AssertionError(f"no row titled {prefix!r}... in {[r['title'] for r in rows]}")


def standard_probe_args(**overrides: str) -> list[str]:
    """The full player session against the default stack."""
    args = {
        "-expect-top": ",".join(TOP_LEVEL),
        "-min-collection": str(LOCAL_TRACKS),
        "-playlist": "/Disco/Charts/Top 60",
        "-search": "tone",
        "-miss-prefix": "[DS] Disco Tone",  # not acquirable: still a miss
    }
    args.update(overrides)
    out: list[str] = []
    for name, value in args.items():
        out += [name, value]
    return out
