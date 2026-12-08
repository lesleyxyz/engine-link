"""``hub``: the command line, and ``run_hub``, which runs the whole hub in this process.

Commands (``hub <command> --help`` for the details):

- ``hub run [--config PATH] [--party]`` starts the hub: storage, providers, resolvers, the
  core, the loopback bridge, party mode when ``[party] enabled`` or ``--party`` (song
  requests: the guest and DJ pages and the cloudflared tunnel, docs/party.md; never fatal)
  and the supervised ``hub-edge`` (``[edge]``, ``hub/edge_process.py``). ``hub`` alone
  does the same. SIGINT and SIGTERM (Ctrl-C), and Ctrl-Break on Windows, stop it
  gracefully; a second one exits at once.
- ``hub check-config [--config PATH]`` validates the config, every ``[providers.<id>]``
  and ``[resolvers.<id>]`` section against its plugin's ``config_model``, and checks that
  the hub-edge binary is there and runs, and reports the external tools (never
  downloading). Exit code 1 on errors.
- ``hub secrets set NAME [--value-stdin] | get NAME [--show] | delete NAME | list``
  manages the secrets store. ``set`` prompts without echo unless ``--value-stdin``;
  ``get`` prints where a secret is set, its value only with ``--show``; ``list`` never
  prints values.
- ``hub beatport-login [--username U] [--password-stdin | --paste-token]`` logs in to
  Beatport and stores the token (``hub.providers.beatport.auth.interactive_login``).
- ``hub spotify-login [--no-browser] [--paste-url URL] [--client-id ID]`` logs in to the
  user's Spotify account (PKCE, the user's own developer app) and stores the token;
  ``hub spotify-logout`` removes it (``hub.providers.spotify.auth``).
- ``hub tools status | install [NAME ...] [--force] | update [NAME ...]`` shows, downloads
  or updates the external tools (ffmpeg, deno, beatportdl, cloudflared; ``[tools]``,
  ``hub/tools``).
- ``hub wanted [--limit N]`` lists the Wanted tracks with their status and notes.
- ``hub get URL [URL ...] [--name NAME] [--dry-run] | --list | --remove NAME`` downloads
  whole lists (playlists, charts, releases, albums, tracks) into the audio cache, through
  the running hub when there is one (its run file), else with the core in this process
  (``hub/getcmd.py``, ``hub/core/downloads.py``).

The config is ``--config``, else ``$HUB_CONFIG``, else ``./config.toml`` (none: the
defaults). Secrets live in the OS keyring when one is usable, else in
``<data_dir>/secrets.json``. ``--no-keyring``, or ``HUB_SECRETS_KEYRING=0`` in the
environment (also for ``hub run``), keeps them in the file only: for headless hosts,
containers and tests. Environment variables such as ``BEATPORT_USERNAME`` override both
and are never written.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import getpass
import inspect
import json
import logging
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import webbrowser
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from pathlib import Path
from typing import Any, NoReturn

import httpx
from pydantic import BaseModel, ValidationError

from hub import __version__
from hub.bridge import BridgeServer, edge_environment
from hub.config import CONFIG_ENV, HubConfig, LoggingConfig, load_config
from hub.core import testtracks
from hub.core.artwork import ArtworkService
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache
from hub.core.catalog import Catalog
from hub.core.clock import Clock, SystemClock
from hub.core.history import SearchHistory
from hub.core.ids import IdRegistry
from hub.core.index import TrackIndex
from hub.core.models import Track
from hub.core.registry import ProviderRegistry
from hub.core.runner import ThreadRunner
from hub.core.search import SearchEngine
from hub.core.service import HubCore
from hub.core.wanted import WantedList
from hub.edge_process import (
    EdgeError,
    EdgeNotFound,
    EdgeProcess,
    edge_staleness,
    locate_edge_binary,
    probe_edge_binary,
    refresh_edge_binary,
)
from hub.logs import forget_secret, register_secret, setup_logging
from hub.party.models import PartyApi, TunnelStatus
from hub.providers.base import Provider, ProviderConfig, ProviderError
from hub.providers.http import ProviderHttpClient, make_shared_client
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import MAX_FILE_SIZE, Resolver
from hub.resolve.chain import PrepareOutcome, ResolverChain
from hub.resolve.wavstream import StreamOnLoad, StreamSettings, migrate_stream_wavs, tone_wav
from hub.runfile import remove_run_file, write_run_file
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore, env_var_name
from hub.tools import ToolManager, prepend_to_path

log = logging.getLogger(__name__)

DB_FILENAME = "hub.sqlite3"
KEYRING_ENV = "HUB_SECRETS_KEYRING"
PROVIDER_GROUP = "hub.providers"
RESOLVER_GROUP = "hub.resolvers"
# ThreadRunner's worker threads are named "<prefix>_<n>"; the CLI looks for them at exit.
RUNNER_THREAD_PREFIX = "hub-sync"
RUNNER_GRACE_S = 5.0  # shutdown waits this long for sync calls still running
STOP_STEP_TIMEOUT_S = 30.0  # one component's stop(), at most
BEATPORT_RATE_LIMIT_PER_S = 2.0  # the brief's starting rate for Beatport
PARTY_TUNNEL_SECRET = "party.tunnel_token"
# The external tools in catalogue order (hub/tools/catalog.py): lists of them follow it.
TOOL_ORDER: tuple[str, ...] = ("ffmpeg", "deno", "beatportdl", "cloudflared")

# The secrets a user sets, by store name ("<namespace>.<name>").
KNOWN_SECRETS: dict[str, str] = {
    "beatport.username": "Beatport login (the provider and beatportdl)",
    "beatport.password": "Beatport login (the provider and beatportdl)",
    "spotify.client_id": "Client ID of your Spotify developer app, if not in"
    " [providers.spotify] client_id",
    "spotify.sp_dc": 'Spotify sp_dc cookie ([providers.spotify] web = "cookie")',
    PARTY_TUNNEL_SECRET: 'Cloudflare tunnel token for [party.tunnel] mode = "named"',
}
# The secrets the hub writes itself when you log in: never set them by hand.
MANAGED_SECRETS: dict[str, str] = {
    "beatport.token": "Beatport API token (hub beatport-login, or the provider's login)",
    "spotify.token": "Spotify login (hub spotify-login, JSON)",
    "spotify.login_pending": "half-finished hub spotify-login --no-browser",
}
# Read by the hub but rarely needed: listed only when set.
OTHER_SECRETS: dict[str, str] = {
    "spotify.totp_secret": "override for the built-in Spotify web TOTP secret",
}
HUB_SECRETS: dict[str, str] = {**KNOWN_SECRETS, **MANAGED_SECRETS, **OTHER_SECRETS}
_SECRET_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*\.[A-Za-z0-9][A-Za-z0-9_.-]*")
_EDGE_ENV_PREFIXES = ("HUB_EDGE_", "HUB_BRIDGE_")

ProviderFactories = Mapping[str, Callable[[], Provider]]
ResolverFactories = Mapping[str, Callable[[], Resolver]]
ReadyCallback = Callable[["HubHandle"], Awaitable[None] | None]


@dataclass
class HubHandle:
    """What ``run_hub`` hands to ``ready`` once everything is up. ``edge_ports`` and
    ``edge_pid`` describe the edge's first run (None: disabled or not ready); ``edge`` is
    the live supervisor. ``party`` is the party service while party mode runs (None: off,
    or it failed to start), with the ports its guest and DJ pages listen on."""

    core: HubCore
    registry: ProviderRegistry
    resolvers: ResolverChain
    db: Database
    data_dir: Path
    library_uuid: str
    bridge_url: str
    bridge_token: str = field(repr=False)
    edge_ports: dict[str, int] | None
    edge_pid: int | None
    edge: EdgeProcess | None = None
    admin_token: str = field(default="", repr=False)  # the bridge's /admin/ (hub get)
    party: PartyApi | None = None
    guest_port: int | None = None  # 127.0.0.1 (and the LAN with [party] lan)
    dj_port: int | None = None  # 127.0.0.1 only


def keyring_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """False when ``HUB_SECRETS_KEYRING`` is 0, false, no or off."""
    value = (os.environ if environ is None else environ).get(KEYRING_ENV, "")
    return value.strip().lower() not in ("0", "false", "no", "off")


def edge_base_environment(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The environment ``hub-edge`` inherits: the hub's own minus ``HUB_EDGE_*`` and
    ``HUB_BRIDGE_*`` (the core sets those) and the hub's secret variables."""
    source = os.environ if environ is None else environ
    secret_vars = {env_var_name(name) for name in HUB_SECRETS}
    return {
        key: value
        for key, value in source.items()
        if not key.upper().startswith(_EDGE_ENV_PREFIXES) and key.upper() not in secret_vars
    }


def edge_command(
    config: HubConfig, edge_binary: Path | str | Sequence[str | os.PathLike[str]] | None = None
) -> list[str]:
    """The edge's argv: ``edge_binary`` (a path, or an argv list for tests), else
    ``[edge] binary``, else the binary found by ``locate_edge_binary``. Unless
    ``edge_binary`` is given, a stale repo-local build is rebuilt first (``[edge]
    auto_build``, ``refresh_edge_binary``). Raises ``EdgeNotFound``. Blocking."""
    if edge_binary is not None and not isinstance(edge_binary, str | os.PathLike):
        argv = [os.fspath(part) for part in edge_binary]
        if not argv:
            raise EdgeNotFound("the hub-edge command is empty")
        return argv
    explicit = edge_binary if edge_binary is not None else config.edge.binary
    path = locate_edge_binary(explicit)
    if edge_binary is None and config.edge.auto_build:
        refresh_edge_binary(path, log=log)
    return [str(path)]


# --------------------------------------------------------------------------------------
# run_hub
# --------------------------------------------------------------------------------------


async def run_hub(
    config: HubConfig,
    *,
    provider_factories: ProviderFactories | None = None,
    resolver_factories: ResolverFactories | None = None,
    edge: bool | None = None,
    edge_ports: tuple[int, int, int] | None = None,
    edge_binary: Path | str | Sequence[str | os.PathLike[str]] | None = None,
    stop_event: asyncio.Event | None = None,
    ready: ReadyCallback | None = None,
    run_file: bool = False,
) -> None:
    """Run the hub until ``stop_event`` is set (or this task is cancelled).

    Startup: storage, providers (failures are logged, never fatal), resolvers, the core,
    the bridge on ``127.0.0.1``, party mode with ``[party] enabled`` (never fatal either),
    then hub-edge (unless ``edge`` is False; None follows ``[edge] enabled``), whose READY
    line it waits for. ``ready(handle)`` runs once all of
    that is up, also when the edge did not get ready (``handle.edge_ports`` is None then;
    the supervisor keeps trying). Shutdown runs in reverse, also after a failed or aborted
    startup. ``provider_factories`` / ``resolver_factories`` replace the entry points;
    ``edge_ports`` is the test-only ``HUB_EDGE_PORTS`` (``(0, 0, -1)``: free ports, no
    discovery); ``edge_binary`` is a path or an argv list. ``run_file`` writes
    ``<data_dir>/hub.run.json`` (``hub/runfile.py``) once the bridge listens, so ``hub get``
    submits to this hub, and removes it at shutdown (``hub run`` sets it). Raises
    ``EdgeNotFound`` before anything starts when the edge is enabled and its binary is
    missing.
    """
    stop = stop_event if stop_event is not None else asyncio.Event()
    edge_enabled = config.edge.enabled if edge is None else edge
    # Filesystem lookups (stat, a PATH scan) and a go build of a stale edge: off the loop.
    command = await asyncio.to_thread(edge_command, config, edge_binary) if edge_enabled else None
    async with contextlib.AsyncExitStack() as stack:
        startup = asyncio.ensure_future(
            _start_hub(
                config,
                stack,
                provider_factories=provider_factories,
                resolver_factories=resolver_factories,
                edge_command=command,
                edge_ports=edge_ports,
                run_file=run_file,
            )
        )
        stopper = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({startup, stopper}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            await _cancel(startup)
            raise
        finally:
            stopper.cancel()
        if not startup.done():
            log.info("stop requested during startup")
            await _cancel(startup)
            return
        handle = startup.result()
        if ready is not None:
            result = ready(handle)
            if inspect.isawaitable(result):
                await result
        await stop.wait()
        log.info("stopping the hub")
    log.info("hub stopped")


async def _cancel(task: asyncio.Future[Any]) -> None:
    task.cancel()
    await asyncio.wait({task})
    if not task.cancelled() and task.exception() is not None:
        log.debug("startup ended with %r while being cancelled", task.exception())


@dataclass
class _Storage:
    """What the storage step created, for its teardown."""

    db: Database
    audio_cache: AudioCache | None = None
    background: BackgroundTasks | None = None
    runner: ThreadRunner | None = None


async def _start_hub(
    config: HubConfig,
    stack: contextlib.AsyncExitStack,
    *,
    provider_factories: ProviderFactories | None,
    resolver_factories: ResolverFactories | None,
    edge_command: list[str] | None,
    edge_ports: tuple[int, int, int] | None,
    run_file: bool = False,
) -> HubHandle:
    """Start everything, pushing each part's teardown onto ``stack`` before starting it,
    so a failed or cancelled startup still stops what did start."""
    data_dir = _data_dir(config)
    clock: Clock = SystemClock()
    log.info("hub %s starting; data in %s", __version__, data_dir)

    # Storage.
    db = Database(data_dir / DB_FILENAME)
    storage = _Storage(db=db)
    stack.push_async_callback(_close_storage, storage)
    await db.open()
    ids = IdRegistry(db, clock)
    await ids.load()
    catalog = Catalog(db, clock)
    background = storage.background = BackgroundTasks(logging.getLogger("hub.background"))
    cache = Cache(
        db,
        clock,
        background,
        memory_items=config.cache.memory_items,
        stale_grace_s=float(config.cache.stale_grace_s),
    )
    index = TrackIndex(db, clock)
    history = SearchHistory(db, clock, keep=config.search.history_size)
    wanted = WantedList(db, clock)
    secrets = SecretsStore(data_dir, use_keyring=keyring_enabled())
    runner = storage.runner = ThreadRunner(thread_name_prefix=RUNNER_THREAD_PREFIX)
    audio_cache = storage.audio_cache = AudioCache(
        db,
        data_dir / "audio",
        clock,
        max_bytes=config.resolve.audio_cache_max_bytes,
        log=logging.getLogger("hub.audio_cache"),
        max_file_size=min(MAX_FILE_SIZE, config.eaas.max_file_size),
        describe=catalog.get,  # names and tags files with the source's own metadata
    )
    await audio_cache.start()
    try:
        await migrate_stream_wavs(db, audio_cache, logging.getLogger("hub.wavstream"))
    except Exception:
        log.exception("could not migrate the streamed WAVs of earlier versions")

    # External tools: whatever is installed goes on PATH now (the resolvers look their
    # programs up on PATH per job); missing ones download in the background.
    await _start_tools(config, data_dir, stack)

    # Providers: a failing one is skipped by the registry; even a registry failure only
    # costs the providers.
    registry = ProviderRegistry(
        config=config,
        cache=cache,
        index=index,
        secrets=secrets,
        http_factory=make_shared_client,
        runner=runner,
        clock=clock,
        background=background,
        log=logging.getLogger("hub.registry"),
        data_dir=data_dir,
        factories=provider_factories,
    )
    stack.push_async_callback(_stop_step, "providers", registry.stop)
    try:
        await registry.start()
    except Exception:
        log.exception("the providers could not be started; running without them")

    # Resolvers.
    http = _ResolverHttp(clock)
    stack.push_async_callback(_stop_step, "resolver HTTP clients", http.aclose)
    core_ref: list[HubCore] = []

    async def on_outcome(track: Track, outcome: PrepareOutcome) -> None:
        if core_ref:
            await core_ref[0].on_prepare_outcome(track, outcome)

    async def on_metadata(track_ref: str, match: Track) -> None:
        if core_ref:
            await core_ref[0].on_match_metadata(track_ref, match)

    chain = ResolverChain(
        config=config,
        clock=clock,
        log=logging.getLogger("hub.resolve"),
        runner=runner,
        data_dir=data_dir,
        background=background,
        index_for=registry.index_view,
        factories=resolver_factories,
        db=db,
        audio_cache=audio_cache,
        secrets=secrets,
        http_factory=http.client_for,
        track_lookup=catalog.get,
        on_outcome=on_outcome,
        provider_call=registry.call,
        on_metadata=on_metadata,
    )
    stack.push_async_callback(_stop_step, "resolvers", chain.stop)
    try:
        await chain.start()
    except Exception:
        log.exception("the resolvers could not be started; running without them")

    # The core.
    artwork = ArtworkService(
        db=db,
        registry=registry,
        background=background,
        clock=clock,
        log=logging.getLogger("hub.artwork"),
        config=config,
    )
    search = SearchEngine(
        config=config,
        registry=registry,
        cache=cache,
        catalog=catalog,
        history=history,
        background=background,
        clock=clock,
        log=logging.getLogger("hub.search"),
    )
    rc = config.resolve
    streamer = StreamOnLoad(
        settings=StreamSettings(
            enabled=rc.stream_on_load,
            junk_bytes=rc.junk_bytes,
            trickle_bytes_per_s=rc.trickle_bytes_per_s,
            junk_chunk=rc.junk_chunk,
            max_length_diff_s=rc.max_length_diff_s,
            stream_format=rc.stream_format,
            free_bytes=rc.free_bytes,
            margin=rc.stream_margin,
        ),
        cache=audio_cache,
        chain=chain,
        clock=clock,
        log=logging.getLogger("hub.wavstream"),
        max_file_size=config.eaas.max_file_size,
    )
    stack.push_async_callback(_stop_step, "stream on load", streamer.close)
    if config.debug.test_tracks:
        try:
            written = await asyncio.to_thread(testtracks.ensure, data_dir, shutil.which("ffmpeg"))
        except Exception:
            log.exception("[debug] test_tracks: could not write the test files")
        else:
            for path in written:
                log.info("[debug] test_tracks: wrote %s", path)
    core = HubCore(
        config=config,
        db=db,
        ids=ids,
        catalog=catalog,
        cache=cache,
        index=index,
        registry=registry,
        resolvers=chain,
        artwork=artwork,
        search=search,
        history=history,
        wanted=wanted,
        background=background,
        clock=clock,
        log=logging.getLogger("hub.core"),
        streamer=streamer,
    )
    core_ref.append(core)
    stack.push_async_callback(_stop_step, "core", core.stop)
    await core.start()
    library_uuid = await core.library_uuid()

    # The bridge: loopback only, whatever server.bind_ip says (that is the edge's).
    bridge = BridgeServer(core, config=config, log=logging.getLogger("hub.bridge"))
    register_secret(bridge.token)
    stack.callback(forget_secret, bridge.token)
    register_secret(bridge.admin_token)
    stack.callback(forget_secret, bridge.admin_token)
    stack.push_async_callback(_stop_step, "bridge", bridge.stop)
    await bridge.start("127.0.0.1", 0)
    if run_file:
        # hub get finds this hub here; gone first at shutdown (before the bridge stops).
        path = await asyncio.to_thread(
            write_run_file, data_dir, url=bridge.url, token=bridge.admin_token
        )
        stack.callback(remove_run_file, data_dir, bridge.admin_token)
        log.info("run file: %s", path)

    # Party mode, before the edge: players see the Requests playlist from their first
    # GetLibrary. A party that fails to start costs only the party.
    party: _Party | None = None
    if config.party.enabled:
        party = await _start_party(
            config,
            stack,
            core=core,
            db=db,
            registry=registry,
            secrets=secrets,
            background=background,
            clock=clock,
        )

    # The edge, last: players only find a hub that can answer them.
    edge_process: EdgeProcess | None = None
    ports: dict[str, int] | None = None
    if edge_command is None:
        log.info("[edge] is off: start hub-edge yourself against the bridge at %s", bridge.url)
    else:
        env = edge_environment(
            bridge,
            config,
            edge_id=library_uuid,
            ports=None if edge_ports is None else ",".join(str(p) for p in edge_ports),
            log_format="json" if config.logging.json_logs else "text",
            base=edge_base_environment(),
        )
        env["HUB_EDGE_LOG_LEVEL"] = config.edge.log_level
        edge_process = EdgeProcess(edge_command, env=env, config=config.edge)
        stack.push_async_callback(_stop_step, "hub-edge", edge_process.stop)
        ports = await edge_process.start()
        if ports is None:
            log.error(
                "hub-edge is not ready%s",
                f" ({edge_process.failure})" if edge_process.gave_up else "; retrying",
            )
    log.info(
        "hub running: providers %s; resolvers %s; bridge %s; party %s; hub-edge %s",
        ", ".join(registry.ids()) or "none",
        ", ".join(chain.ids()) or "none",
        bridge.url,
        "off" if party is None else f"guest port {party.guest_port}, DJ port {party.dj_port}",
        "off" if edge_process is None else (f"pid {edge_process.pid}" if ports else "not ready"),
    )
    return HubHandle(
        core=core,
        registry=registry,
        resolvers=chain,
        db=db,
        data_dir=data_dir,
        library_uuid=library_uuid,
        bridge_url=bridge.url,
        bridge_token=bridge.token,
        edge_ports=ports,
        edge_pid=None if edge_process is None else edge_process.pid,
        edge=edge_process,
        admin_token=bridge.admin_token,
        party=None if party is None else party.service,
        guest_port=None if party is None else party.guest_port,
        dj_port=None if party is None else party.dj_port,
    )


# --------------------------------------------------------------------------------------
# Party mode (hub/party, docs/party.md)
# --------------------------------------------------------------------------------------


@dataclass
class _Party:
    """What ``_start_party`` started."""

    service: PartyApi
    guest_port: int
    dj_port: int


def with_party(config: HubConfig) -> HubConfig:
    """``config`` with ``[party] enabled`` on (``hub run --party``); ``config`` itself is
    left as it is."""
    return config.model_copy(update={"party": config.party.model_copy(update={"enabled": True})})


async def _start_party(
    config: HubConfig,
    stack: contextlib.AsyncExitStack,
    *,
    core: HubCore,
    db: Database,
    registry: ProviderRegistry,
    secrets: SecretsStore,
    background: BackgroundTasks,
    clock: Clock,
) -> _Party | None:
    """Start party mode: the party service, the Requests playlist in the core, the guest
    and DJ pages and the tunnel. Never fatal: when any step fails (a port in use, a
    broken module), what did start is stopped again and the hub runs on without the
    party (None)."""
    steps = contextlib.AsyncExitStack()
    # Pushed first: a startup cancelled midway still stops what did start.
    stack.push_async_callback(steps.aclose)
    try:
        return await _party_steps(
            config,
            steps,
            core=core,
            db=db,
            registry=registry,
            secrets=secrets,
            background=background,
            clock=clock,
        )
    except Exception:
        log.exception("party mode could not start; the hub runs on without it")
        await steps.aclose()
        return None


async def _party_steps(
    config: HubConfig,
    stack: contextlib.AsyncExitStack,
    *,
    core: HubCore,
    db: Database,
    registry: ProviderRegistry,
    secrets: SecretsStore,
    background: BackgroundTasks,
    clock: Clock,
) -> _Party:
    # Imported here: only a hub with a party needs the web servers, the tunnel and QR
    # codes, and a broken party module must not keep the hub from starting.
    from hub.party.qr import qr_terminal
    from hub.party.service import PartyService
    from hub.party.tunnel import Tunnel, find_cloudflared
    from hub.party.web import DjServer, GuestServer

    party = config.party
    service = PartyService(
        config=config,
        db=db,
        core=core,
        registry=registry,
        clock=clock,
        log=logging.getLogger("hub.party"),
    )
    stack.push_async_callback(_stop_step, "party", service.stop)
    await service.start()
    core.set_party(service, title=party.playlist_title)
    stack.callback(core.set_party, None, title=party.playlist_title)
    dj_token = await service.dj_token()
    register_secret(dj_token)
    stack.callback(forget_secret, dj_token)

    # The guest page on loopback (the tunnel's origin) and, with lan = true, on the LAN
    # address (every interface when server.bind_ip is not set, loopback included).
    hosts = ["127.0.0.1"]
    lan_host: str | None = None
    if party.lan:
        lan_host = str(config.server.bind_ip) if config.server.bind_ip is not None else "0.0.0.0"
        hosts = [lan_host] if lan_host == "0.0.0.0" else list(dict.fromkeys([*hosts, lan_host]))
    guest = GuestServer(service, config=party, log=logging.getLogger("hub.party.guest"))
    stack.push_async_callback(_stop_step, "party guest page", guest.stop)
    guest_port = await guest.start(hosts, party.guest_port)
    dj = DjServer(service, config=party, log=logging.getLogger("hub.party.dj"))
    stack.push_async_callback(_stop_step, "party DJ page", dj.stop)
    dj_port = await dj.start(party.dj_port)
    local_url = f"http://127.0.0.1:{guest_port}"
    lan_url: str | None = None
    if lan_host is not None:
        address = lan_host if lan_host != "0.0.0.0" else await asyncio.to_thread(_lan_address)
        lan_url = f"http://{address}:{guest_port}" if address else None
    service.set_local_urls(local_url, lan_url)
    log.info(
        "party: guest page on %s%s; DJ page on http://127.0.0.1:%d/dj",
        local_url,
        f" and {lan_url}" if lan_url else "",
        dj_port,
    )

    # The DJ link carries the DJ token: never in the log. On a terminal it is shown;
    # when stderr goes elsewhere (a log file, a service manager), into a file only this
    # user can read.
    dj_link = f"http://127.0.0.1:{dj_port}/dj?t={dj_token}"
    if _stderr_is_terminal():
        _console(
            f"\nParty mode: the DJ page is {dj_link}\n"
            "  (open it on this computer; the link signs you in, keep it to yourself)"
        )
    else:
        link_file = _data_dir(config) / "party" / "dj-link.txt"
        try:
            await asyncio.to_thread(_write_private, link_file, dj_link + "\n")
            log.info("party: the DJ page's link is in %s", link_file)
        except OSError as exc:
            log.warning("party: could not write the DJ link file (%s)", type(exc).__name__)
    if party.open_browser:
        threading.Thread(
            target=_open_browser, args=(dj_link,), name="hub-party-browser", daemon=True
        ).start()

    async def announce() -> None:
        await _announce_guest_link(service, qr_terminal)

    tunnel_config = party.tunnel
    if tunnel_config.mode == "off":
        service.set_tunnel(TunnelStatus(mode="off", state="off"))
        await announce()  # the LAN link, if there is one
        return _Party(service=service, guest_port=guest_port, dj_port=dj_port)

    last_url: str | None = None

    def on_change(status: TunnelStatus) -> None:
        # Called by the tunnel's supervisor: never raises into it.
        nonlocal last_url
        try:
            service.set_tunnel(status)
        except Exception:
            log.exception("party: could not record the tunnel's state")
        if status.url and status.url != last_url:
            last_url = status.url
            try:
                background.spawn(announce(), name="party: guest link")
            except Exception:
                log.exception("party: could not announce the guest link")

    token: str | None = None
    if tunnel_config.mode == "named":
        token = await _read_secret(secrets, PARTY_TUNNEL_SECRET)
        if token is None:
            log.warning(
                '[party.tunnel] mode = "named" needs the secret %s (hub secrets set %s)',
                PARTY_TUNNEL_SECRET,
                PARTY_TUNNEL_SECRET,
            )
        else:
            register_secret(token)
            stack.callback(forget_secret, token)
    tunnel = Tunnel(
        config=tunnel_config,
        origin_url=local_url,
        token=token,
        find_binary=lambda: find_cloudflared(config),
        on_change=on_change,
        log=logging.getLogger("hub.party.tunnel"),
        # Like hub-edge: the hub's environment minus its own secret variables.
        env=edge_base_environment(),
        # Ours, so a ~/.cloudflared/config.yml cannot change what is published.
        config_file=_data_dir(config) / "party" / "cloudflared.yml",
    )
    stack.push_async_callback(_stop_step, "party tunnel", tunnel.stop)
    await tunnel.start()
    return _Party(service=service, guest_port=guest_port, dj_port=dj_port)


async def _read_secret(secrets: SecretsStore, name: str) -> str | None:
    try:
        value = await secrets.get(name)
    except Exception as exc:
        log.warning("could not read the secret %s (%s)", name, type(exc).__name__)
        return None
    return value or None


async def _announce_guest_link(service: PartyApi, qr: Callable[[str], str]) -> None:
    """Log the guest link (what the QR code encodes) and show it with its QR code on the
    console: stderr, not the log, whose lines may be JSON."""
    try:
        link = await service.guest_link()
    except Exception:
        log.exception("party: could not build the guest link")
        return
    if not link:
        return
    log.info("party: guest link %s", link)
    try:
        code = qr(link)
    except Exception:
        log.exception("party: could not draw the guest link's QR code")
        code = ""
    plain = f"\nParty mode: guests open\n  {link}"
    if not code:
        _console(plain)
        return
    _console(f"\nParty mode: guests scan this QR code, or open\n  {link}\n{code}", plain=plain)


def _console(text: str, *, plain: str | None = None) -> None:
    """``text`` on stderr for the person running ``hub run``. When the stream cannot
    encode it (a redirected stream in a legacy Windows code page cannot encode the QR
    code's blocks), ``plain`` instead, else ``text`` with "?" for what it cannot show.
    Never fails."""
    fallback = text if plain is None else plain
    variants = [text, *([plain] if plain is not None else [])]
    variants.append(fallback.encode("ascii", "replace").decode("ascii"))
    for variant in variants:
        try:
            print(variant, file=sys.stderr, flush=True)
        except UnicodeEncodeError:
            continue
        except (OSError, ValueError):
            pass  # no console (a closed or missing stream)
        return


def _stderr_is_terminal() -> bool:
    try:
        return sys.stderr is not None and sys.stderr.isatty()
    except (OSError, ValueError):
        return False


def _write_private(path: Path, text: str) -> None:
    """``text`` into ``path``, readable by this user only (0600 where that applies)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(text)
    with contextlib.suppress(OSError):
        os.chmod(path, 0o600)


def _open_browser(url: str) -> None:
    try:
        webbrowser.open(url)
    except Exception as exc:
        log.warning("party: could not open the DJ page in a browser (%s)", type(exc).__name__)


def _lan_address() -> str | None:
    """This computer's address on the network its default route uses, or None. A UDP
    connect only picks the route: nothing is sent."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("10.254.254.254", 1))
            address = str(sock.getsockname()[0])
    except OSError:
        return None
    return None if address.startswith(("0.", "127.")) else address


# --------------------------------------------------------------------------------------
# External tools
# --------------------------------------------------------------------------------------


TOOLS_FOR_RESOLVER: dict[str, tuple[str, ...]] = {
    "ytdlp": ("ffmpeg", "deno"),
    "ytmatch": ("ffmpeg", "deno"),
    "beatportdl": ("beatportdl",),
}


def tools_for_resolvers(config: HubConfig) -> list[str]:
    """The tools the resolvers in ``[resolve] order`` run, in catalogue order."""
    wanted: set[str] = set()
    for rid in config.resolve.order:
        wanted.update(TOOLS_FOR_RESOLVER.get(rid, ()))
        if rid == "beatportdl" and config.resolver_section(rid).get("quality") == "medium-hls":
            wanted.add("ffmpeg")  # beatportdl remuxes the HLS stream with ffmpeg
    return [name for name in TOOL_ORDER if name in wanted]


def party_needs_cloudflared(config: HubConfig) -> bool:
    """Party mode runs a tunnel with the managed (or PATH) cloudflared: ``[party]`` on,
    ``[party.tunnel] mode`` not "off" and no ``[party.tunnel] binary`` of its own."""
    party = config.party
    return party.enabled and party.tunnel.mode != "off" and party.tunnel.binary is None


def tools_needed(config: HubConfig) -> list[str]:
    """The tools ``hub run`` makes sure of, in catalogue order: the resolvers' tools,
    plus cloudflared for party mode's tunnel."""
    wanted = set(tools_for_resolvers(config))
    if party_needs_cloudflared(config):
        wanted.add("cloudflared")
    return [name for name in TOOL_ORDER if name in wanted]


def tools_dir(config: HubConfig, data_dir: Path) -> Path:
    return Path(config.tools.dir) if config.tools.dir is not None else data_dir / "tools"


async def _start_tools(
    config: HubConfig, data_dir: Path, stack: contextlib.AsyncExitStack
) -> ToolManager | None:
    """Create the ToolManager, put the tools already there on PATH and start the
    background download of missing ones. Never fails startup and never waits for a
    download."""
    try:
        tools = ToolManager(
            tools_dir(config, data_dir),
            settings=config.tools,
            log=logging.getLogger("hub.tools"),
        )
        _prepend_tool_dirs(await asyncio.to_thread(tools.bin_dirs))
    except Exception:
        log.exception("the tool manager could not be started; using tools on PATH only")
        return None
    # Only tools the manager's catalogue knows (a tool it lacks is looked up on PATH).
    names = [n for n in tools_needed(config) if n in tools.names and config.tools.tool(n).enabled]
    task: asyncio.Task[None] | None = None
    if names and config.tools.auto_download:
        task = asyncio.create_task(_ensure_tools(tools, names), name="hub-tools-ensure")

    async def stop() -> None:
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task})
        await tools.aclose()

    stack.push_async_callback(_stop_step, "tools", stop)
    return tools


async def _ensure_tools(tools: ToolManager, names: list[str]) -> None:
    log.info("tools: checking %s", ", ".join(names))
    try:
        found = await tools.ensure_all(names)
        _prepend_tool_dirs(await asyncio.to_thread(tools.bin_dirs))
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("tools: the background check failed")
        return
    for name in names:
        path = found.get(name)
        if path is not None:
            log.info("tools: %s ready at %s", name, path)
        else:
            log.info("tools: %s not installed; see hub tools status", name)


def _prepend_tool_dirs(dirs: list[Path]) -> None:
    if dirs:
        prepend_to_path(dirs)
        log.debug("tools on PATH: %s", ", ".join(str(d) for d in dirs))


async def _stop_step(name: str, stop: Callable[[], Awaitable[Any]]) -> None:
    """One teardown step: bounded, and never in the way of the next one."""
    log.debug("stopping: %s", name)
    try:
        async with asyncio.timeout(STOP_STEP_TIMEOUT_S):
            await stop()
    except TimeoutError:
        log.error("stopping %s took longer than %g s; going on", name, STOP_STEP_TIMEOUT_S)
    except Exception:
        log.exception("stopping %s failed", name)


async def _close_storage(storage: _Storage) -> None:
    if storage.audio_cache is not None:
        await _stop_step("audio cache", storage.audio_cache.close)
    if storage.background is not None:
        await _stop_step("background tasks", storage.background.close)
    if storage.runner is not None:
        storage.runner.shutdown()
        await _wait_for_runner(storage.runner, RUNNER_GRACE_S)
    await _stop_step("database", storage.db.close)


async def _wait_for_runner(runner: ThreadRunner, grace_s: float) -> bool:
    """Wait for the sync calls still running in the runner's threads. Python cannot stop
    them, and the interpreter would wait for them at exit (``hub run`` exits hard then)."""
    step = 0.05
    for _ in range(max(1, round(grace_s / step))):
        if not runner.running:
            return True
        await asyncio.sleep(step)
    if runner.running:
        log.warning(
            "%d call(s) into provider libraries still running %g s after shutdown",
            runner.running,
            grace_s,
        )
        return False
    return True


class _ResolverHttp:
    """``ResolverChain(http_factory=...)``: one HTTP client per resolver, created on its
    first request (most resolvers never make one) and closed at shutdown."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._clients: dict[str, httpx.AsyncClient] = {}
        self._lock = asyncio.Lock()
        self._closed = False

    def client_for(self, resolver_id: str) -> _LazyHttp:
        return _LazyHttp(self, resolver_id)

    async def http_for(self, resolver_id: str) -> ProviderHttpClient:
        async with self._lock:
            if self._closed:
                raise RuntimeError("the hub is shutting down")
            client = self._clients.get(resolver_id)
            if client is None:
                # Building a client loads CA certificates from disk: off the event loop.
                client = await asyncio.to_thread(make_shared_client)
                self._clients[resolver_id] = client
        return ProviderHttpClient(client, provider_id=resolver_id, clock=self._clock)

    async def aclose(self) -> None:
        async with self._lock:
            self._closed = True
            clients, self._clients = list(self._clients.values()), {}
        for client in clients:
            with contextlib.suppress(Exception):
                await client.aclose()


class _LazyHttp:
    """``ProviderHttp`` for one resolver; the client is made on the first request."""

    def __init__(self, owner: _ResolverHttp, resolver_id: str) -> None:
        self._owner = owner
        self._resolver_id = resolver_id
        self._http: ProviderHttpClient | None = None

    async def _get(self) -> ProviderHttpClient:
        if self._http is None:
            self._http = await self._owner.http_for(self._resolver_id)
        return self._http

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        return await (await self._get()).request(method, url, **kwargs)

    async def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return await (await self._get()).get(url, **kwargs)

    async def post(self, url: str, **kwargs: Any) -> httpx.Response:
        return await (await self._get()).post(url, **kwargs)


# --------------------------------------------------------------------------------------
# hub run: signals and the process exit
# --------------------------------------------------------------------------------------


def _hard_exit(code: int) -> NoReturn:
    logging.shutdown()
    os._exit(code)


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop, stop: asyncio.Event
) -> Callable[[], None]:
    """SIGINT/SIGTERM (Windows: SIGINT, SIGBREAK) set ``stop``; a second one exits at
    once. Returns a function that puts the previous handlers back."""
    received = 0

    def request(name: str) -> None:
        nonlocal received
        received += 1
        if received == 1:
            log.info("%s received; stopping (send it again to exit at once)", name)
            stop.set()
        else:
            log.warning("%s received again; exiting now", name)
            _hard_exit(130)

    if sys.platform != "win32":
        installed: list[signal.Signals] = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, request, sig.name)
            except (NotImplementedError, RuntimeError, ValueError):
                continue
            installed.append(sig)

        def restore_posix() -> None:
            for sig in installed:
                with contextlib.suppress(Exception):
                    loop.remove_signal_handler(sig)

        return restore_posix

    # Windows has no loop.add_signal_handler. A signal.signal handler runs in the main
    # thread between bytecodes, and the proactor loop wakes up for signals.
    def handler(signum: int, _frame: object) -> None:
        loop.call_soon_threadsafe(request, signal.Signals(signum).name)

    previous: dict[int, Any] = {}
    for name in ("SIGINT", "SIGBREAK", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            previous[sig] = signal.signal(sig, handler)
        except (ValueError, OSError):  # not the main thread
            continue

    def restore_windows() -> None:
        for sig, old in previous.items():
            with contextlib.suppress(ValueError, OSError, TypeError):
                signal.signal(sig, old)

    return restore_windows


async def _serve(config: HubConfig) -> None:
    stop = asyncio.Event()
    restore = _install_signal_handlers(asyncio.get_running_loop(), stop)
    try:
        await run_hub(config, stop_event=stop, run_file=True)
    finally:
        restore()


def busy_runner_threads(timeout: float) -> list[str]:
    """Names of the runner's worker threads still alive after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    for thread in threading.enumerate():
        if thread.name.startswith(f"{RUNNER_THREAD_PREFIX}_") and thread.is_alive():
            thread.join(max(0.0, deadline - time.monotonic()))
    return [
        t.name
        for t in threading.enumerate()
        if t.name.startswith(f"{RUNNER_THREAD_PREFIX}_") and t.is_alive()
    ]


def _exit_hard_if_stuck(code: int, timeout: float = 1.0) -> None:
    """The interpreter joins pool threads at exit, so one stuck in a provider library
    (yt-dlp waiting on a dead socket) would keep ``hub run`` from ever exiting."""
    busy = busy_runner_threads(timeout)
    if busy:
        log.warning("exiting hard: worker threads still busy (%s)", ", ".join(busy))
        _hard_exit(code)


# --------------------------------------------------------------------------------------
# The CLI
# --------------------------------------------------------------------------------------


def cli(argv: Sequence[str] | None = None) -> int:
    """The ``hub`` command (also ``python -m hub``). Returns the exit code."""
    args_list = list(sys.argv[1:] if argv is None else argv)
    if not args_list or (
        args_list[0].startswith("-") and args_list[0] not in ("-h", "--help", "--version")
    ):
        args_list.insert(0, "run")  # "hub" and "hub --config x.toml" run the hub
    parser = build_parser()
    try:
        args = parser.parse_args(args_list)
    except SystemExit as exc:  # --help, --version and usage errors
        return exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 2)
    handler: Callable[[argparse.Namespace], int] = args.handler
    return handler(args)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hub",
        description="SC Live 4 Discovery Hub: an Engine Remote Library source with pluggable"
        " providers. Without a command, runs the hub.",
        epilog=f"Secrets: the OS keyring when usable, else <data_dir>/secrets.json;"
        f" --no-keyring or {KEYRING_ENV}=0 keeps them in the file only.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    # SUPPRESS: given before or after a subcommand, the option keeps its value.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--config",
        metavar="PATH",
        default=argparse.SUPPRESS,
        help=f"config file (default: ${CONFIG_ENV}, else ./config.toml)",
    )
    keyring = argparse.ArgumentParser(add_help=False)
    keyring.add_argument(
        "--no-keyring",
        action="store_true",
        default=argparse.SUPPRESS,
        help=f"never use the OS keyring, only <data_dir>/secrets.json (or {KEYRING_ENV}=0)",
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")

    run = commands.add_parser(
        "run", parents=[common, keyring], help="start the hub (core, bridge and hub-edge)"
    )
    run.add_argument(
        "--party",
        action="store_true",
        help="party mode for this run: song requests from the guests' phones ([party]"
        " enabled, docs/party.md)",
    )
    run.set_defaults(handler=_cmd_run)

    check = commands.add_parser(
        "check-config",
        parents=[common],
        help="validate the config, the plugin sections and the hub-edge binary",
    )
    check.set_defaults(handler=_cmd_check_config)

    secrets = commands.add_parser(
        "secrets", parents=[common, keyring], help="manage the secrets the hub uses"
    )
    actions = secrets.add_subparsers(dest="action", metavar="ACTION", required=True)
    s_set = actions.add_parser(
        "set", parents=[common, keyring], help="store a secret (prompts without echo)"
    )
    s_set.add_argument("name", help="e.g. beatport.username")
    s_set.add_argument(
        "--value-stdin", action="store_true", help="read the value from stdin instead"
    )
    s_get = actions.add_parser(
        "get", parents=[common, keyring], help="tell whether and where a secret is set"
    )
    s_get.add_argument("name")
    s_get.add_argument("--show", action="store_true", help="print the value itself")
    s_delete = actions.add_parser(
        "delete", parents=[common, keyring], help="remove a secret from keyring and file"
    )
    s_delete.add_argument("name")
    actions.add_parser(
        "list", parents=[common, keyring], help="the secrets the hub uses and where each is set"
    )
    actions.add_parser(
        "export-to-file",
        parents=[common, keyring],
        help="copy the secrets in the OS keyring into <data_dir>/secrets.json (to move them"
        " to another computer with the data directory)",
    )
    actions.add_parser(
        "import-to-keyring",
        parents=[common, keyring],
        help="move the secrets in <data_dir>/secrets.json into this computer's OS keyring",
    )
    secrets.set_defaults(handler=_cmd_secrets)

    login = commands.add_parser(
        "beatport-login",
        parents=[common, keyring],
        help="log in to Beatport and store the API token",
        description="Log in with a Beatport username and password (prompted, or the stored"
        " ones), or store the JSON that https://api.beatport.com/v4/auth/o/token/ returned"
        " after logging in on https://api.beatport.com/v4/docs/ (--paste-token).",
    )
    login.add_argument("--username", help="Beatport username (default: prompt or stored)")
    how = login.add_mutually_exclusive_group()
    how.add_argument("--password-stdin", action="store_true", help="read the password from stdin")
    how.add_argument(
        "--paste-token", action="store_true", help="read the token JSON from stdin instead"
    )
    login.set_defaults(handler=_cmd_beatport_login)

    sp_login = commands.add_parser(
        "spotify-login",
        parents=[common, keyring],
        help="log in to your Spotify account and store the token",
        description="Log in with your own Spotify developer app (PKCE: a Client ID, no"
        " client secret). Opens the browser and catches the redirect on redirect_uri; with"
        " --no-browser it prints the URL and asks for the address the browser ends on.",
    )
    sp_login.add_argument(
        "--no-browser",
        action="store_true",
        help="headless: print the login URL and ask for the redirected URL",
    )
    sp_login.add_argument(
        "--paste-url",
        metavar="URL",
        help="finish a --no-browser login started earlier with the redirected URL",
    )
    sp_login.add_argument(
        "--client-id",
        metavar="ID",
        help="Client ID (default: [providers.spotify] client_id, else the secret"
        " spotify.client_id)",
    )
    sp_login.add_argument(
        "--redirect-uri", metavar="URI", help="default: [providers.spotify] redirect_uri"
    )
    sp_login.set_defaults(handler=_cmd_spotify_login)
    sp_logout = commands.add_parser(
        "spotify-logout", parents=[common, keyring], help="remove the stored Spotify login"
    )
    sp_logout.set_defaults(handler=_cmd_spotify_logout)

    tools = commands.add_parser(
        "tools",
        parents=[common],
        help="show, download or update ffmpeg, deno, beatportdl and cloudflared",
        description="External tools the resolvers (and party mode's tunnel) run. Downloads"
        " are pinned and verified (SHA-256) and go to [tools] dir (default"
        " <data_dir>/tools).",
    )
    tool_names = ", ".join(TOOL_ORDER)
    t_actions = tools.add_subparsers(dest="action", metavar="ACTION", required=True)
    t_actions.add_parser("status", parents=[common], help="where each tool comes from")
    t_install = t_actions.add_parser(
        "install", parents=[common], help="download the tools (default: all enabled)"
    )
    t_install.add_argument("names", nargs="*", metavar="NAME", help=tool_names)
    t_install.add_argument("--force", action="store_true", help="download again")
    t_update = t_actions.add_parser(
        "update", parents=[common], help="move managed tools to the pinned version"
    )
    t_update.add_argument("names", nargs="*", metavar="NAME", help=tool_names)
    tools.set_defaults(handler=_cmd_tools)

    wanted = commands.add_parser(
        "wanted", parents=[common], help="list the Wanted tracks with status and notes"
    )
    wanted.add_argument(
        "--limit", type=_positive_int, default=50, help="at most this many (default 50)"
    )
    wanted.set_defaults(handler=_cmd_wanted)

    get = commands.add_parser(
        "get",
        parents=[common, keyring],
        help="download whole playlists, charts, releases, albums or tracks into the cache",
        description=(
            "Download every track of Beatport charts, releases, tracks and playlists,"
            " Spotify playlists, albums and tracks, and YouTube playlists and videos into"
            " the hub's audio cache, through the normal download chain. Each link becomes a"
            " playlist in the Downloads folder on the player (all links go into one with"
            " --name). With the hub running, it does the work and this command follows it;"
            " otherwise the core runs here until the lists are done. Failed tracks go on"
            " Wanted."
        ),
    )
    get.add_argument("urls", nargs="*", metavar="URL", help="a playlist, chart, album, ... link")
    get.add_argument(
        "--name", help="put every link's tracks in the list of this name (added to if it exists)"
    )
    get.add_argument(
        "--dry-run", action="store_true", help="only list what would be fetched and what is there"
    )
    get.add_argument(
        "--remove",
        metavar="NAME",
        help="remove a list (by name, id or link) from Downloads; its files stay",
    )
    get.add_argument(
        "--list", dest="show_lists", action="store_true", help="show the lists and their state"
    )
    get.set_defaults(handler=_cmd_get)

    test_wav = commands.add_parser(
        "test-wav",
        help="write a tone WAV laid out like a stream-on-load WAV (padding chunk included)",
        description=(
            "Write a short sine tone as a WAV with the same layout as a stream-on-load WAV:"
            " RIFF, fmt (PCM s16le, 44,100 Hz, stereo), a padding chunk of zeros, data."
            " Copy it to a USB stick and load it on the player: when it plays (and its"
            " length and waveform look right), the player's WAV reader skips the padding."
            ' If it does not, try --chunk LIST and set [resolve] junk_chunk = "LIST".'
        ),
    )
    test_wav.add_argument("out", metavar="OUT.wav", type=Path, help="the file to write")
    test_wav.add_argument(
        "--seconds", type=float, default=10.0, help="tone length in seconds (default 10)"
    )
    test_wav.add_argument(
        "--junk-bytes",
        type=int,
        default=400_000,
        help="padding chunk size in bytes (default 400000, as [resolve] junk_bytes)",
    )
    test_wav.add_argument(
        "--chunk",
        choices=["JUNK", "LIST"],
        default="JUNK",
        help="padding chunk: JUNK (default) or LIST (LIST/INFO/ICMT)",
    )
    test_wav.set_defaults(handler=_cmd_test_wav)

    test_m4a = commands.add_parser(
        "test-m4a",
        parents=[common],
        help="register stream-on-load test tracks (M4A and WAV) in a Hub tests folder",
        description=(
            "Write a tone in exactly the stream-on-load M4A layout (ftyp, a big free box,"
            " moov, mdat, a trailing free box; encoded with ffmpeg) and one in the WAV"
            " layout (JUNK padding chunk) into <data_dir>/test-tracks. While they are there,"
            ' the running hub shows them in a "Hub tests" playlist at the end of the'
            " library: load each on the player. --remove deletes them again."
        ),
    )
    test_m4a.add_argument(
        "--seconds", type=float, default=30.0, help="tone length in seconds (default 30)"
    )
    test_m4a.add_argument(
        "--free-bytes",
        type=int,
        default=400_000,
        help="the leading free box in bytes (default 400000, as [resolve] free_bytes)",
    )
    test_m4a.add_argument(
        "--tail-bytes",
        type=int,
        default=200_000,
        help="the trailing free box in bytes (default 200000; 0: none)",
    )
    test_m4a.add_argument("--remove", action="store_true", help="delete the test tracks")
    test_m4a.set_defaults(handler=_cmd_test_m4a)
    return parser


def _cmd_test_m4a(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    data_dir = _data_dir(config)
    if args.remove:
        gone = testtracks.remove(data_dir)
        print("removed the hub test tracks" if gone else "no hub test tracks to remove")
        return 0
    if not 0 < args.seconds <= 600:
        _err("hub test-m4a: --seconds must be between 0 and 600")
        return 2
    if args.free_bytes < 8 or args.tail_bytes < 0:
        _err("hub test-m4a: --free-bytes must be at least 8 and --tail-bytes not negative")
        return 2
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        _err("hub test-m4a: ffmpeg is not on PATH (it encodes the test tone)")
        return 1
    try:
        m4a, layout = testtracks.write_m4a_test(
            data_dir,
            ffmpeg=ffmpeg,
            seconds=args.seconds,
            free_bytes=args.free_bytes,
            tail_bytes=args.tail_bytes,
        )
        wav = testtracks.write_wav_test(data_dir, seconds=args.seconds)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        _err(f"hub test-m4a: {exc}")
        return 1
    print(
        f"wrote {m4a} ({layout.total} bytes: ftyp, free {layout.free_total}, moov"
        f" {len(layout.moov)}, mdat {layout.mdat_size}, trailing free {layout.tail})"
    )
    print(f"wrote {wav} ({wav.stat().st_size} bytes, JUNK padding)")
    print(
        'The running hub shows them in the "Hub tests" playlist within a few seconds.'
        " Load both on the player; hub test-m4a --remove hides them again."
    )
    return 0


def _cmd_test_wav(args: argparse.Namespace) -> int:
    if not 0 < args.seconds <= 600:
        _err("hub test-wav: --seconds must be between 0 and 600")
        return 2
    if args.junk_bytes < 0:
        _err("hub test-wav: --junk-bytes must not be negative")
        return 2
    try:
        data = tone_wav(args.seconds, junk_bytes=args.junk_bytes, junk_chunk=args.chunk)
        args.out.write_bytes(data)
    except (OSError, ValueError) as exc:
        _err(f"hub test-wav: {exc}")
        return 1
    print(
        f"wrote {args.out} ({len(data)} bytes: {args.seconds:g} s of 440 Hz tone,"
        f" {args.chunk} padding of {args.junk_bytes} bytes)"
    )
    return 0


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number") from None
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def _err(message: str) -> None:
    print(message, file=sys.stderr)


def _load(args: argparse.Namespace) -> tuple[HubConfig, str] | None:
    """The config and a description of where it came from; None (reported) on errors."""
    given: str | None = getattr(args, "config", None) or os.environ.get(CONFIG_ENV) or None
    path = Path(given or "config.toml")
    if given and not path.is_file():
        _err(f"hub: config file not found: {path}")
        return None
    try:
        config = load_config(path)
    except tomllib.TOMLDecodeError as exc:
        _err(f"hub: {path} is not valid TOML: {exc}")
        return None
    except ValidationError as exc:
        _err(f"hub: {path} is not a valid config:\n{_validation_lines(exc, '  ')}")
        return None
    except OSError as exc:
        _err(f"hub: cannot read {path}: {exc}")
        return None
    source = str(path.resolve()) if path.is_file() else "defaults (no config.toml found)"
    return config, source


def _validation_lines(exc: ValidationError, indent: str = "") -> str:
    # Locations and messages only: never the offending values.
    return "\n".join(
        f"{indent}{'.'.join(str(p) for p in err.get('loc', ())) or '(top level)'}: {err.get('msg', '')}"
        for err in exc.errors(include_url=False, include_input=False, include_context=False)
    )


def _validation_summary(exc: ValidationError) -> str:
    return "; ".join(_validation_lines(exc).splitlines()) or "invalid"


def _data_dir(config: HubConfig) -> Path:
    return Path(os.path.abspath(config.server.data_dir))


def _use_keyring(args: argparse.Namespace) -> bool:
    return not getattr(args, "no_keyring", False) and keyring_enabled()


def _quiet_logging() -> None:
    """Library warnings for the short commands: readable, on stderr."""
    setup_logging(LoggingConfig(level="WARNING", json_logs=False))


# -- hub run ---------------------------------------------------------------------------


def _cmd_run(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, source = loaded
    if getattr(args, "no_keyring", False):
        os.environ[KEYRING_ENV] = "0"  # run_hub reads it, like a value from the shell
    party = bool(getattr(args, "party", False))
    if party:
        config = with_party(config)
    setup_logging(config.logging)
    log.info("config: %s%s", source, " (party mode: --party)" if party else "")
    code = 0
    try:
        asyncio.run(_serve(config))
    except KeyboardInterrupt:
        code = 130
    except EdgeError as exc:
        log.error("%s", exc)
        code = 1
    except Exception:
        log.exception("the hub failed")
        code = 1
    _exit_hard_if_stuck(code)
    return code


# -- hub check-config ------------------------------------------------------------------


class _Report:
    def __init__(self) -> None:
        self.errors = 0
        self.warnings = 0

    @staticmethod
    def section(title: str) -> None:
        print(title)

    @staticmethod
    def _line(tag: str, text: str) -> None:
        print(f"  {tag:<8}{text}")

    def ok(self, text: str) -> None:
        self._line("ok", text)

    def off(self, text: str) -> None:
        self._line("off", text)

    def warn(self, text: str) -> None:
        self.warnings += 1
        self._line("warning", text)

    def error(self, text: str) -> None:
        self.errors += 1
        self._line("error", text)


def _cmd_check_config(args: argparse.Namespace) -> int:
    _quiet_logging()
    loaded = _load(args)
    if loaded is None:
        print("1 error")
        return 1
    config, source = loaded
    print(f"Config: {source}")
    report = _Report()
    _check_server(config, report)
    _check_providers(config, report)
    _check_resolvers(config, report)
    _check_edge(config, report)
    _check_tools(config, report)
    print(
        f"{report.errors} error{'s' if report.errors != 1 else ''},"
        f" {report.warnings} warning{'s' if report.warnings != 1 else ''}"
    )
    return 1 if report.errors else 0


def _check_server(config: HubConfig, report: _Report) -> None:
    server = config.server
    report.section("Server ([server]):")
    report.ok(f"display_name {server.display_name!r}")
    if server.bind_ip is None:
        report.ok("bind_ip not set: hub-edge serves on every interface")
    elif _is_local_address(str(server.bind_ip)):
        report.ok(f"bind_ip {server.bind_ip} is an address of this computer")
    else:
        report.error(f"bind_ip {server.bind_ip} is not an address of this computer")
    if server.allow_clients:
        report.ok("allow_clients " + ", ".join(str(net) for net in server.allow_clients))
    else:
        report.warn("allow_clients is empty: every client on the network may connect")
    data_dir = _data_dir(config)
    if data_dir.exists() and not data_dir.is_dir():
        report.error(f"data_dir {data_dir} is not a directory")
    else:
        report.ok(f"data_dir {data_dir}{'' if data_dir.exists() else ' (made on first run)'}")


def _is_local_address(ip: str) -> bool:
    # A UDP socket on an ephemeral port binds only to an address this computer has.
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind((ip, 0))
    except OSError:
        return False
    return True


def _load_entry_point(ep: Any, report: _Report, label: str) -> Any | None:
    try:
        return ep.load()
    except Exception as exc:
        report.error(f"{label}: cannot be imported ({type(exc).__name__}: {_one_line(exc)})")
        return None


def _one_line(exc: BaseException) -> str:
    text = " ".join(str(exc).split())
    return text[:200]


def _check_providers(config: HubConfig, report: _Report) -> None:
    report.section("Providers ([providers.<id>]):")
    try:
        found = list(entry_points(group=PROVIDER_GROUP))
    except Exception as exc:
        report.error(f"cannot list the {PROVIDER_GROUP} entry points ({exc})")
        return
    known: set[str] = set()
    for ep in sorted(found, key=lambda e: e.name):
        if ep.name in known:
            continue
        target = _load_entry_point(ep, report, ep.name)
        if target is None:
            known.add(ep.name)
            continue
        declared = getattr(target, "id", None)
        pid = declared if isinstance(declared, str) and declared else ep.name
        known.update({pid, ep.name})
        model = getattr(target, "config_model", ProviderConfig)
        if not (isinstance(model, type) and issubclass(model, BaseModel)):
            report.error(f"{pid}: its config_model is not a pydantic model")
            continue
        try:
            section = model.model_validate(config.provider_section(pid))
        except ValidationError as exc:
            report.error(f"{pid}: invalid [providers.{pid}]: {_validation_summary(exc)}")
            continue
        if not getattr(section, "enabled", True):
            report.off(f"{pid}: disabled")
        else:
            report.ok(pid)
    for name in sorted(set(config.providers) - known):
        report.warn(f"[providers.{name}] matches no installed provider (a typo?); it is ignored")


def _check_resolvers(config: HubConfig, report: _Report) -> None:
    order = list(dict.fromkeys(config.resolve.order))
    report.section(f"Resolvers (resolve.order = [{', '.join(order)}]):")
    found: dict[str, Any] = {}
    try:
        for entry in entry_points(group=RESOLVER_GROUP):
            found.setdefault(entry.name, entry)
    except Exception as exc:
        report.error(f"cannot list the {RESOLVER_GROUP} entry points ({exc})")
        return
    for rid in order:
        ep = found.get(rid)
        if ep is None:
            report.error(f"{rid}: no installed resolver has this id ({', '.join(sorted(found))})")
            continue
        target = _load_entry_point(ep, report, rid)
        if target is None:
            continue
        model = getattr(target, "config_model", None)
        section = config.resolver_section(rid)
        if model is None:
            if section:
                report.warn(f"{rid}: takes no settings; [resolvers.{rid}] is ignored")
            else:
                report.ok(rid)
            continue
        try:
            model.model_validate(section)
        except ValidationError as exc:
            report.error(f"{rid}: invalid [resolvers.{rid}]: {_validation_summary(exc)}")
            continue
        report.ok(rid)
    for name in sorted(set(config.resolvers) - set(order)):
        report.warn(f"[resolvers.{name}] is not used: {name!r} is not in resolve.order")


def _check_edge(config: HubConfig, report: _Report) -> None:
    report.section("hub-edge ([edge]):")
    if not config.edge.enabled:
        report.off("[edge] enabled = false: hub run starts no hub-edge")
        return
    try:
        path = locate_edge_binary(config.edge.binary)
    except EdgeNotFound as exc:
        report.error(str(exc))
        return
    ok, detail = probe_edge_binary([str(path)])
    if ok:
        report.ok(f"{path}: {detail}")
    else:
        report.error(f"{path}: {detail}")
    source, rebuilds = edge_staleness(path, auto_build=config.edge.auto_build)
    if source is None:
        return
    if rebuilds:
        report.ok(f"{path}: stale (will rebuild on hub run): {source} is newer")
    else:
        why = (
            "[edge] auto_build = false"
            if not config.edge.auto_build
            else "not the repo-local build, or Go is not on PATH"
        )
        report.warn(f"{path}: stale, {source} is newer; hub run starts it as it is ({why})")


def _check_tools(config: HubConfig, report: _Report) -> None:
    # Reports only: check-config never downloads anything.
    base = tools_dir(config, _data_dir(config))
    report.section(f"Tools ([tools], {base}):")
    try:
        manager = ToolManager(base, settings=config.tools)
        rows = manager.status()
    except Exception as exc:
        report.error(f"cannot inspect the tools ({type(exc).__name__}: {_one_line(exc)})")
        return
    needed = set(tools_needed(config))
    for row in rows:
        name = row["name"]
        note = row.get("note") or ""
        note = f" ({note})" if note and note != "downloaded on demand" else ""
        if not row.get("enabled", True):
            report.off(f"{name}: disabled")
        elif row["source"] != "missing":
            version = f" {row['version']}" if row.get("version") else ""
            report.ok(f"{name}{version}: {row['source']}, {row['path']}")
        elif config.tools.prefer_system and "on PATH" in (row.get("note") or ""):
            report.ok(f"{name}: not needed{note}")
        elif name not in needed and name == "cloudflared":
            report.off(f"{name}: not installed; only party mode's tunnel needs it")
        elif name not in needed:
            report.off(f"{name}: not installed; no resolver in resolve.order needs it")
        elif config.tools.auto_download:
            report.warn(f"{name}: not installed yet; hub run downloads it{note}")
        else:
            report.warn(f"{name}: missing and auto_download is off (hub tools install){note}")


# -- hub secrets -----------------------------------------------------------------------


def _cmd_secrets(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    store = SecretsStore(_data_dir(config), use_keyring=_use_keyring(args))
    action: str = args.action
    if action == "list":
        return asyncio.run(_secrets_list(store))
    if action == "export-to-file":
        return asyncio.run(_secrets_export(store, _data_dir(config)))
    if action == "import-to-keyring":
        return asyncio.run(_secrets_import(store))
    name: str = args.name
    if not _SECRET_NAME_RE.fullmatch(name):
        _err(f"hub: {name!r} is not a secret name (<namespace>.<name>, e.g. beatport.username)")
        return 2
    if name not in HUB_SECRETS:
        _err(f"hub: note: the hub itself does not use {name!r} (known: {', '.join(KNOWN_SECRETS)})")
    elif name in MANAGED_SECRETS and action == "set":
        _err(f"hub: note: the hub manages {name!r} itself when you log in")
    if action == "set":
        value = _read_secret_value(name, from_stdin=args.value_stdin)
        if not value:
            _err("hub: empty value; nothing stored")
            return 1
        return asyncio.run(_secrets_set(store, name, value))
    if action == "get":
        return asyncio.run(_secrets_get(store, name, show=args.show))
    return asyncio.run(_secrets_delete(store, name))


def _read_stdin_value() -> str:
    # The whole of stdin minus the line break a shell or a pipe adds at the end.
    return sys.stdin.read().rstrip("\r\n")


def _read_secret_value(name: str, *, from_stdin: bool) -> str:
    if from_stdin:
        return _read_stdin_value()
    return getpass.getpass(f"Value for {name} (not echoed): ")


def _read_secrets_file(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


async def _secret_source(store: SecretsStore, name: str) -> str | None:
    """Where the value the hub would use comes from: env, keyring, file, or None."""
    if os.environ.get(env_var_name(name)):
        return "env"
    value = await store.get(name)
    if value is None:
        return None
    in_file = (await asyncio.to_thread(_read_secrets_file, store.path)).get(name)
    return "file" if in_file == value else "keyring"


def _env_note(name: str) -> None:
    var = env_var_name(name)
    if os.environ.get(var):
        _err(f"hub: note: ${var} is set and overrides the stored value")


async def _secrets_set(store: SecretsStore, name: str, value: str) -> int:
    try:
        await store.set(name, value)
    except OSError as exc:
        _err(f"hub: could not store {name}: {exc}")
        return 1
    in_file = name in await asyncio.to_thread(_read_secrets_file, store.path)
    print(f"{name} stored in {store.path if in_file else 'the OS keyring'}")
    _env_note(name)
    return 0


async def _secrets_get(store: SecretsStore, name: str, *, show: bool) -> int:
    source = await _secret_source(store, name)
    if source is None:
        print("not set")
        return 1
    if show:
        value = await store.get(name)
        print(value or "")
    else:
        print(f"set ({source})")
    return 0


async def _secrets_delete(store: SecretsStore, name: str) -> int:
    env_set = bool(os.environ.get(env_var_name(name)))
    source = None if env_set else await _secret_source(store, name)
    try:
        await store.delete(name)
    except OSError as exc:
        _err(f"hub: could not delete {name}: {exc}")
        return 1
    if env_set:
        print(f"{name}: removed any stored copy")
        _env_note(name)
    elif source is None:
        print(f"{name} was not stored")
    else:
        print(f"{name} deleted from the {source}")
    return 0


async def _secrets_export(store: SecretsStore, data_dir: Path) -> int:
    """Copy every hub secret that lives in the OS keyring into secrets.json, so it travels
    with the data directory. The keyring keeps its copy; values are never printed."""
    file_store = SecretsStore(data_dir, use_keyring=False)
    copied: list[str] = []
    for name in HUB_SECRETS:
        if name == "spotify.login_pending":
            continue  # a half-finished login is useless elsewhere
        source = await _secret_source(store, name)
        if source == "env":
            _err(
                f"hub: note: {name} comes from ${env_var_name(name)}; set it on the other computer too"
            )
            continue
        if source != "keyring":
            continue
        value = await store.get(name)
        if value:
            await file_store.set(name, value)
            copied.append(name)
    if not copied:
        print(f"Nothing to copy: no hub secret is in the OS keyring (file: {file_store.path})")
        return 0
    print(f"Copied {len(copied)} secret(s) into {file_store.path}: {', '.join(copied)}")
    print(
        "That file now holds them in plain text: move it with the data directory, run"
        " `hub secrets import-to-keyring` on the other computer, and delete this copy"
        " afterwards (`hub secrets list` here still shows the keyring ones)."
    )
    return 0


async def _secrets_import(store: SecretsStore) -> int:
    """Move the secrets in secrets.json into the OS keyring (each set removes the file copy)."""
    if not store.use_keyring:
        _err("hub: the keyring is switched off (--no-keyring or HUB_SECRETS_KEYRING=0)")
        return 2
    data = await asyncio.to_thread(_read_secrets_file, store.path)
    names = [
        n for n, v in data.items() if isinstance(v, str) and v and _SECRET_NAME_RE.fullmatch(n)
    ]
    if not names:
        print(f"Nothing to import: {store.path} holds no secrets")
        return 0
    for name in names:
        await store.set(name, data[name])
    if not store.keyring_in_use:
        _err(
            f"hub: no usable OS keyring here; the secrets stay in {store.path} (the hub reads them there)"
        )
        return 1
    left = await asyncio.to_thread(_read_secrets_file, store.path)
    moved = [n for n in names if n not in left]
    print(f"Moved {len(moved)} secret(s) into the OS keyring: {', '.join(moved)}")
    if len(moved) < len(names):
        _err(f"hub: still in {store.path}: {', '.join(n for n in names if n in left)}")
        return 1
    return 0


async def _secrets_list(store: SecretsStore) -> int:
    in_file = await asyncio.to_thread(_read_secrets_file, store.path)
    others = sorted(set(in_file) - set(KNOWN_SECRETS) - set(MANAGED_SECRETS))
    others += [n for n in OTHER_SECRETS if n not in others and os.environ.get(env_var_name(n))]
    sections = [
        ("To set (hub secrets set <name>)", list(KNOWN_SECRETS)),
        ("Managed by the hub (login)", list(MANAGED_SECRETS)),
        ("Other", others),
    ]
    rows: list[tuple[str, list[tuple[str, str, str]]]] = []
    for title, names in sections:
        section: list[tuple[str, str, str]] = []
        for name in names:
            source = await _secret_source(store, name)
            state = f"set ({source})" if source else "not set"
            section.append((name, state, HUB_SECRETS.get(name, "")))
        if section:
            rows.append((title, section))
    in_use = store.keyring_in_use  # None: never consulted (everything came from env)
    keyring = (
        "OS keyring not consulted"
        if in_use is None
        else ("OS keyring in use" if in_use else "no OS keyring")
    )
    print(f"Secrets ({keyring}; file {store.path}; environment variables override both):")
    width = max(len(name) for _title, section in rows for name, _state, _about in section)
    for title, section in rows:
        print(f"{title}:")
        for name, state, about in section:
            print(f"  {name:<{width}}  {state:<15} {about}".rstrip())
    return 0


# -- hub beatport-login ----------------------------------------------------------------

_PASTE_HELP = (
    "Log in on https://api.beatport.com/v4/docs/, then paste the JSON your browser received"
    " from https://api.beatport.com/v4/auth/o/token/ and end with Ctrl-D"
    " (Ctrl-Z then Enter on Windows):"
)


def _cmd_beatport_login(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    username: str | None = (args.username or "").strip() or None
    password: str | None = None
    pasted: str | None = None
    if args.paste_token:
        if sys.stdin.isatty():
            _err(_PASTE_HELP)
        pasted = sys.stdin.read()
        if not pasted.strip():
            _err("hub: nothing was pasted")
            return 1
    elif args.password_stdin:
        password = _read_stdin_value()
        if not password:
            _err("hub: empty password on stdin")
            return 1
    elif sys.stdin.isatty():
        if username is None:
            prompt = "Beatport username (empty: use the stored login): "
            username = input(prompt).strip() or None
        if username is not None:
            password = getpass.getpass("Beatport password (not echoed): ")
    store = SecretsStore(_data_dir(config), use_keyring=_use_keyring(args))
    try:
        status = asyncio.run(_beatport_login(store, username, password, pasted))
    except ProviderError as exc:
        _err(f"hub: Beatport login failed: {exc}")
        return 1
    except OSError as exc:
        _err(f"hub: could not store the Beatport login: {exc}")
        return 1
    print(status)
    return 0


async def _beatport_login(
    store: SecretsStore, username: str | None, password: str | None, pasted: str | None
) -> str:
    from hub.providers.beatport import auth as beatport_auth

    client = await asyncio.to_thread(make_shared_client)
    try:
        http = ProviderHttpClient(
            client, provider_id="beatport", rate_limit_per_s=BEATPORT_RATE_LIMIT_PER_S
        )
        return await beatport_auth.interactive_login(
            store.view("beatport"),
            http,
            username=username,
            password=password,
            pasted_json=pasted,
        )
    finally:
        await client.aclose()


# -- hub spotify-login / spotify-logout -------------------------------------------------


def _spotify_section(config: HubConfig) -> Any:
    from hub.providers.spotify import SpotifyConfig

    return SpotifyConfig.model_validate(config.provider_section("spotify"))


def _cmd_spotify_login(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    try:
        section = _spotify_section(config)
    except ValidationError as exc:
        _err(f"hub: invalid [providers.spotify]: {_validation_summary(exc)}")
        return 1
    client_id = (args.client_id or "").strip() or section.client_id
    redirect_uri = (args.redirect_uri or "").strip() or section.redirect_uri
    store = SecretsStore(_data_dir(config), use_keyring=_use_keyring(args))
    try:
        status = asyncio.run(
            _spotify_login(
                store,
                client_id=client_id,
                redirect_uri=redirect_uri,
                scopes=section.scopes,
                open_browser=not args.no_browser,
                paste_url=args.paste_url,
            )
        )
    except ProviderError as exc:
        _err(f"hub: Spotify login failed: {exc}")
        return 1
    except ValueError as exc:  # a malformed --client-id or --redirect-uri
        _err(f"hub: Spotify login failed: {exc}")
        return 1
    except OSError as exc:
        _err(f"hub: could not store the Spotify login: {exc}")
        return 1
    print(status)
    return 0


async def _spotify_login(store: SecretsStore, **kwargs: Any) -> str:
    from hub.providers.spotify import interactive_login

    return await interactive_login(store.view("spotify"), **kwargs)


def _cmd_spotify_logout(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    store = SecretsStore(_data_dir(config), use_keyring=_use_keyring(args))
    try:
        status = asyncio.run(_spotify_logout(store))
    except OSError as exc:
        _err(f"hub: could not remove the Spotify login: {exc}")
        return 1
    print(status)
    return 0


async def _spotify_logout(store: SecretsStore) -> str:
    from hub.providers.spotify import logout

    return await logout(store.view("spotify"))


# -- hub tools -------------------------------------------------------------------------


def _cmd_tools(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    names: list[str] = list(getattr(args, "names", []) or [])
    base = tools_dir(config, _data_dir(config))
    manager = ToolManager(base, settings=config.tools, log=logging.getLogger("hub.tools"))
    unknown = [n for n in names if n not in manager.names]
    if unknown:
        _err(f"hub: unknown tool(s) {', '.join(unknown)} (known: {', '.join(manager.names)})")
        return 2
    return asyncio.run(
        _tools(manager, args.action, names, force=bool(getattr(args, "force", False)))
    )


async def _tools(manager: ToolManager, action: Any, names: list[str], *, force: bool) -> int:
    from hub.tools.cli import tools_command

    try:
        return await tools_command(manager, action, names, force=force)
    finally:
        await manager.aclose()


# -- hub get ---------------------------------------------------------------------------


def _cmd_get(args: argparse.Namespace) -> int:
    from hub.getcmd import GetArgs, run_get, safe_stdout

    if not args.urls and not args.remove and not args.show_lists:
        _err("hub get: give one or more links, or --list, or --remove NAME")
        return 2
    if args.urls and (args.remove or args.show_lists):
        _err("hub get: links cannot be combined with --list or --remove")
        return 2
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    if getattr(args, "no_keyring", False):
        os.environ[KEYRING_ENV] = "0"  # run_hub reads it, like a value from the shell
    _quiet_logging()
    safe_stdout()
    get_args = GetArgs(
        urls=list(args.urls),
        name=(args.name or "").strip() or None,
        dry_run=bool(args.dry_run),
        remove=args.remove,
        show_lists=bool(args.show_lists),
    )

    def out(line: str) -> None:
        print(line, flush=True)

    code = 1
    try:
        code = asyncio.run(run_get(config, get_args, data_dir=_data_dir(config), out=out))
    except KeyboardInterrupt:
        out("hub get: stopped; the lists are kept and continue the next time the hub runs")
        code = 130
    except EdgeError as exc:
        _err(f"hub get: {exc}")
    _exit_hard_if_stuck(code)
    return code


# -- hub wanted ------------------------------------------------------------------------


def _cmd_wanted(args: argparse.Namespace) -> int:
    loaded = _load(args)
    if loaded is None:
        return 1
    config, _source = loaded
    _quiet_logging()
    return asyncio.run(_list_wanted(_data_dir(config) / DB_FILENAME, args.limit))


def _track_label(ref: str, track: Track | None) -> str:
    if track is None:
        return ref
    title = track.title
    if track.mix and track.mix.casefold() not in title.casefold():
        title = f"{title} ({track.mix})"
    artists = ", ".join(track.artists)
    return f"{artists} - {title}  [{ref}]" if artists else f"{title}  [{ref}]"


async def _list_wanted(db_path: Path, limit: int) -> int:
    if not await asyncio.to_thread(db_path.is_file):
        print(f"Wanted is empty (no database at {db_path} yet)")
        return 0
    clock = SystemClock()
    db = Database(db_path)
    await db.open()
    try:
        wanted = WantedList(db, clock)
        entries = await wanted.list(limit=limit)
        total = await wanted.count()
        tracks = await Catalog(db, clock).get_many([entry.ref for entry in entries])
    finally:
        await db.close()
    if not entries:
        print("Wanted is empty")
        return 0
    print(f"Wanted: {len(entries)} of {total}, most recently requested first")
    print(f"  {'STATUS':<10} {'LAST REQUESTED':<16} {'TIMES':>5}  TRACK")
    for entry in entries:
        when = entry.last_requested_at.astimezone().strftime("%Y-%m-%d %H:%M")
        label = _track_label(entry.ref, tracks.get(entry.ref))
        print(f"  {entry.status:<10} {when:<16} {entry.request_count:>5}  {label}")
        if entry.note:
            print(f"  {'':<34}note: {entry.note}")
        if entry.context:
            print(f"  {'':<34}from: {entry.context}")
    return 0
