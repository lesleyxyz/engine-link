"""``hub get``: whole lists (playlists, charts, releases, albums, single tracks) into the
hub's audio cache, through the normal acquisition chain (``hub/core/downloads.py``).

Two modes, chosen by itself:

- **The hub is running** (its run file, ``hub/runfile.py``, names a bridge that answers):
  the links go to it through the bridge's admin endpoints and the hub does the work, so the
  players see the tracks become ready in the Downloads folder. This command follows the
  progress; Ctrl-C only stops following.
- **It is not**: the core runs in this process, without the edge, until the lists are
  done. Ctrl-C stops it; the lists are stored, and the next ``hub run`` (or ``hub get``)
  continues them.

Output: one line per track as it finishes, then a summary per list (downloaded, already
had, failed with the reason). Failed tracks are on Wanted, where retries go on as usual.
Exit code 0 when every link was read and no track failed, else 1.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import httpx

from hub.bridge import API_PREFIX
from hub.config import HubConfig
from hub.core.clock import SystemClock
from hub.core.downloads import (
    DownloadEvent,
    DownloadList,
    DownloadManager,
    GetResult,
    Progress,
)
from hub.runfile import RunInfo, read_run_file
from hub.storage.db import Database

ADMIN = f"{API_PREFIX}/admin/get"
CONNECT_TIMEOUT_S = 3.0
LONG_POLL_S = 25.0
LOCAL_POLL_S = 1.0
SUBMIT_TIMEOUT_S = 1800.0  # reading links: a long YouTube playlist, an album lookup per track
STATUS_WORDS = {
    "downloaded": "downloaded",
    "had": "already had",
    "failed": "failed",
    "pending": "pending",
}

Out = Callable[[str], None]


class HubLost(Exception):
    """The running hub stopped answering."""


class _Hub(Protocol):
    async def get(self, urls: Sequence[str], name: str | None, dry_run: bool) -> GetResult: ...

    async def progress(self, list_id: int, since: int) -> Progress | None: ...

    async def lists(self) -> list[DownloadList]: ...

    async def remove(self, name: str) -> DownloadList | None: ...


@dataclass
class GetArgs:
    urls: list[str] = field(default_factory=list)
    name: str | None = None
    dry_run: bool = False
    remove: str | None = None
    show_lists: bool = False


# --------------------------------------------------------------------------------------
# The two ways to reach the core
# --------------------------------------------------------------------------------------


class RemoteHub:
    """The running hub, through the bridge's admin endpoints."""

    def __init__(self, info: RunInfo, client: httpx.AsyncClient) -> None:
        self.info = info
        self._client = client

    @classmethod
    async def connect(cls, info: RunInfo) -> RemoteHub | None:
        """A client for the hub ``info`` names, or None when nothing answers there (a run
        file left by a hub that is gone)."""
        client = httpx.AsyncClient(
            base_url=info.url,
            headers={"Authorization": f"Bearer {info.token}"},
            trust_env=False,  # loopback: never through a proxy
            timeout=httpx.Timeout(SUBMIT_TIMEOUT_S, connect=CONNECT_TIMEOUT_S),
        )
        try:
            resp = await client.get(ADMIN, timeout=CONNECT_TIMEOUT_S * 2)
        except httpx.HTTPError:
            await client.aclose()
            return None
        if resp.status_code != 200:
            await client.aclose()
            return None
        return cls(info, client)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _call(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        try:
            return await self._client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            raise HubLost(f"the hub stopped answering ({type(exc).__name__})") from None

    @staticmethod
    def _error(resp: httpx.Response) -> str:
        try:
            return str(resp.json().get("error") or resp.status_code)
        except ValueError:
            return f"HTTP {resp.status_code}"

    async def get(self, urls: Sequence[str], name: str | None, dry_run: bool) -> GetResult:
        resp = await self._call(
            "POST", ADMIN, json={"urls": list(urls), "name": name, "dry_run": dry_run}
        )
        if resp.status_code != 200:
            raise HubLost(f"the hub refused the links: {self._error(resp)}")
        return GetResult.model_validate(resp.json())

    async def progress(self, list_id: int, since: int) -> Progress | None:
        resp = await self._call(
            "GET",
            f"{ADMIN}/{list_id}",
            params={"since": since, "wait": LONG_POLL_S},
            timeout=httpx.Timeout(LONG_POLL_S + 30, connect=CONNECT_TIMEOUT_S),
        )
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            raise HubLost(self._error(resp))
        return Progress.model_validate(resp.json())

    async def lists(self) -> list[DownloadList]:
        resp = await self._call("GET", ADMIN)
        if resp.status_code != 200:
            raise HubLost(self._error(resp))
        return [DownloadList.model_validate(item) for item in resp.json().get("lists", [])]

    async def remove(self, name: str) -> DownloadList | None:
        resp = await self._call("POST", f"{ADMIN}/remove", json={"name": name})
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            raise HubLost(self._error(resp))
        return DownloadList.model_validate(resp.json()["removed"])


class LocalHub:
    """The core running in this process (``DownloadManager`` of its ``HubCore``)."""

    def __init__(self, manager: DownloadManager) -> None:
        self._manager = manager

    async def get(self, urls: Sequence[str], name: str | None, dry_run: bool) -> GetResult:
        return await self._manager.get(urls, name=name, dry_run=dry_run)

    async def progress(self, list_id: int, since: int) -> Progress | None:
        return await self._manager.progress(list_id, since, timeout=LOCAL_POLL_S)

    async def lists(self) -> list[DownloadList]:
        return await self._manager.lists()

    async def remove(self, name: str) -> DownloadList | None:
        return await self._manager.remove(name)


# --------------------------------------------------------------------------------------
# The command
# --------------------------------------------------------------------------------------


async def run_get(
    config: HubConfig,
    args: GetArgs,
    *,
    data_dir: Path,
    out: Out = print,
    run_core: Callable[..., Any] | None = None,
) -> int:
    """``hub get``; returns the exit code. ``run_core`` is ``hub.main.run_hub`` (passed in
    to keep this module free of the CLI's imports; tests pass their own)."""
    info = read_run_file(data_dir)
    if info is not None:
        remote = await RemoteHub.connect(info)
        if remote is not None:
            out(f"hub get: the hub is running (pid {info.pid}); it does the work")
            try:
                return await drive(remote, args, out)
            except HubLost as exc:
                out(f"hub get: {exc}; the lists carry on when the hub runs again")
                return 1
            finally:
                await remote.aclose()
        out(f"hub get: ignoring a stale run file ({data_dir / 'hub.run.json'})")
    if args.show_lists or args.remove:
        return await _offline(config, data_dir, args, out)
    if run_core is None:
        from hub.main import run_hub

        run_core = run_hub
    out("hub get: the hub is not running; running its core here (no players)")
    code = 1
    stop = asyncio.Event()

    async def ready(handle: Any) -> None:
        nonlocal code
        try:
            code = await drive(LocalHub(handle.core.downloads), args, out)
        finally:
            stop.set()

    # No party either: its pages and tunnel are for the hub with players.
    quiet = config.model_copy(update={"party": config.party.model_copy(update={"enabled": False})})
    await run_core(quiet, edge=False, stop_event=stop, ready=ready)
    return code


async def _offline(config: HubConfig, data_dir: Path, args: GetArgs, out: Out) -> int:
    """``--list`` and ``--remove`` without a running hub: the database only."""
    from hub.core.catalog import Catalog
    from hub.core.ids import IdRegistry
    from hub.core.wanted import WantedList
    from hub.main import DB_FILENAME

    path = data_dir / DB_FILENAME
    if not path.is_file():
        out("No downloads yet")
        return 0 if args.show_lists else 1
    clock = SystemClock()
    db = Database(path)
    await db.open()
    try:
        manager = DownloadManager(
            config=config,
            db=db,
            ids=IdRegistry(db, clock),
            catalog=Catalog(db, clock),
            registry=None,
            resolvers=None,
            wanted=WantedList(db, clock),
            clock=clock,
            log=logging.getLogger("hub.downloads"),
        )
        return await drive(LocalHub(manager), args, out)
    finally:
        await db.close()


async def drive(hub: _Hub, args: GetArgs, out: Out) -> int:
    """Run one ``hub get`` against ``hub``; returns the exit code."""
    if args.show_lists:
        _print_lists(await hub.lists(), out)
        return 0
    if args.remove:
        removed = await hub.remove(args.remove)
        if removed is None:
            out(f"hub get: no list called {args.remove!r} (hub get --list shows them)")
            return 1
        out(
            f"removed {removed.name!r} ({_tracks(removed.total)}) from Downloads;"
            " the downloaded files stay in the audio cache"
        )
        return 0
    result = await hub.get(args.urls, args.name, args.dry_run)
    for error in result.errors:
        out(f"  {error.url}: {error.error}")
    if args.dry_run:
        _print_previews(result, out)
        return 1 if result.errors else 0
    failed = bool(result.errors)
    for item in result.lists:
        failed = not await _follow(hub, item, result.seq, out) or failed
    return 1 if failed else 0


async def _follow(hub: _Hub, item: DownloadList, since: int, out: Out) -> bool:
    """Print the list's tracks as they finish, then its summary; True when none failed."""
    todo = item.pending
    out(
        f'"{item.name}": {_tracks(item.total)}, {todo} to get (Downloads/{item.name} on the player)'
    )
    final = item
    failures: list[DownloadEvent] = []
    while True:
        progress = await hub.progress(item.id, since)
        if progress is None:
            out(f'"{item.name}" was removed')
            return False
        for event in progress.events:
            out(_event_line(event))
            if event.status == "failed":
                failures.append(event)
            elif event.status == "downloaded":
                failures = [f for f in failures if f.ref != event.ref]
        since = progress.seq
        final = progress.download
        if not final.running and not progress.events:
            break
    out(
        f'"{final.name}": {final.downloaded} downloaded, {final.had} already had,'
        f" {final.failed} failed" + (f", {final.pending} still to get" if final.pending else "")
    )
    for event in failures:
        out(f"  failed: {event.label}: {event.note or 'no reason given'}")
    if final.pending:
        out("  the rest continues the next time the hub runs (hub run, or hub get again)")
    return final.failed == 0 and not failures


def _tracks(count: int) -> str:
    return f"{count} track" if count == 1 else f"{count} tracks"


def _event_line(event: DownloadEvent) -> str:
    width = len(str(event.total))
    word = STATUS_WORDS.get(event.status, event.status)
    line = f"  [{event.position:>{width}}/{event.total}] {word:<11} {event.label}"
    if event.status in ("downloaded", "had") and event.resolver:
        line += f"  ({event.resolver})"
    elif event.status == "failed" and event.note:
        line += f": {event.note}"
    return line


def _print_previews(result: GetResult, out: Out) -> None:
    for preview in result.previews:
        have = sum(1 for t in preview.tracks if t.have)
        out(
            f"{preview.title}  [{preview.provider} {preview.kind}]: {_tracks(len(preview.tracks))},"
            f" {len(preview.tracks) - have} to get, {have} already there"
        )
        width = len(str(len(preview.tracks)))
        for number, track in enumerate(preview.tracks, 1):
            state = f"have ({track.have})" if track.have else "get"
            out(f"  [{number:>{width}}/{len(preview.tracks)}] {state:<14} {track.label}")
    if not result.previews and not result.errors:
        out("nothing to fetch")


def _print_lists(lists: Sequence[DownloadList], out: Out) -> None:
    if not lists:
        out("No downloads yet")
        return
    out(f"  {'ID':>4}  {'TRACKS':>6}  {'DONE':>5}  {'FAILED':>6}  NAME")
    for item in lists:
        done = item.downloaded + item.had
        state = "  (downloading)" if item.running else ""
        out(f"  {item.id:>4}  {item.total:>6}  {done:>5}  {item.failed:>6}  {item.name}{state}")


def safe_stdout() -> None:
    """Track names in any script must not crash a console that cannot show them."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            with contextlib.suppress(Exception):
                reconfigure(errors="replace")
