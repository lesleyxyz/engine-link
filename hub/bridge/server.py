"""The bridge server: docs/bridge-api.md on top of ``CoreAPI``, on loopback.

Every request must carry ``Authorization: Bearer <token>`` (401 otherwise). The
``/admin/`` endpoints (``hub get`` submitting to the running hub) take another token, the
admin token in the run file (``hub/runfile.py``), never the edge's, and only from a
loopback address. Requests
carry ``X-Hub-Budget-Ms``, the time the edge can still wait; the core answers within it
from cache or with partial results, and a backstop answers what an endpoint has (an
empty list, empty browse columns) if the core still overruns, so a slow provider never
turns into a 5xx. Errors are JSON ``{"error": ...}``: 400 malformed, 401 token, 404
unknown track or token, 500 a core bug.

``/media/<token>`` streams an ``AudioSource`` with single byte ranges (200 or 206,
``Content-Length``, ``Content-Range`` on 206 and 416, the total being the size ``/track``
announced). The headers go out at once; a source still being acquired then streams as
its bytes arrive (its size is known up front), and one that breaks aborts the connection.
The token is only ever a database key.

``/artwork/<artwork_id>`` serves the thumbnail a row's ``artwork_id`` names. Ids change
whenever the image does (``core/display.artwork_id``), so the edge caches by id. A
thumbnail still being made answers ``503`` with ``Retry-After`` and ``{"error": ...,
"code": "not_ready"}`` at once while it is fetched in the background (the edge must not
remember that as a miss); the lists showing it are refreshed when it lands, and their rows
carry its new id. ``404`` means there is none.

``/changes`` long-polls a log of the core's change batches numbered by a ``seq`` that
increases within this process (it starts at 1, so ``since=0`` is the edge's "what is
the current seq" and a restarted core shows up as a lower ``seq``).

Handlers are cancelled when the edge drops the request (a player typed on and cancelled
its search): a cancelled ``/search`` stops, so a superseded keystroke never reaches the
remote providers. Work that must finish anyway (``/track`` for GetTrack queues the
Wanted path, ``/loading``, a ``/list`` whose provider call is under way) is shielded.
A ``/list`` answered empty by the backstop announces its playlist once the late answer
has tracks, so the list on screen refreshes. ``/filters`` never fails: errors and
overruns answer empty lists.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import ipaddress
import json
import logging
import math
import re
import secrets
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, ClassVar, TypeVar

from aiohttp import hdrs, web
from aiohttp.typedefs import Handler
from pydantic import BaseModel, ValidationError

from hub import __version__
from hub.bridge.models import (
    AdminGetRequest,
    AdminRemoveRequest,
    BridgeChange,
    ChangesResponse,
    InfoResponse,
    ListRequest,
    LoadingRequest,
    PlaylistsResponse,
    SearchRequest,
    TrackRequest,
    TrackResponse,
    TracksResponse,
    bridge_filters,
    bridge_playlist,
    bridge_track,
    bridge_tracks,
    filter_field,
    sort_field,
)
from hub.bridge.perf import (
    AnalysisWrite,
    PerformanceWrite,
    analysis_answer,
    bridge_performance,
    write_answer,
)
from hub.config import HubConfig
from hub.core.api import ArtworkNotReady, ChangeBatch, ChangeSubscription, CoreAPI, UnknownId
from hub.core.changes import merge_batches
from hub.core.downloads import DownloadManager
from hub.core.models import SearchFilterOptions, SortSpec, TrackFilter
from hub.resolve.base import AudioSource, SourceChanged

T = TypeVar("T")
M = TypeVar("M", bound=BaseModel)

API_PREFIX = "/bridge/v1"
BUDGET_HEADER = "X-Hub-Budget-Ms"
LONG_POLL_S = 25.0
ADMIN_PREFIX = f"{API_PREFIX}/admin/"
MAX_BUDGET_S = 120.0  # a larger X-Hub-Budget-Ms is treated as this
# What hub-edge's budgets add to the core's own deadlines (HUB_EDGE_CAPS_MS): time for
# wire ids, the catalog and the rows after the providers' wait. A list may have
# thousands of rows; a search at most search.max_results.
EDGE_SEARCH_HEADROOM_MS = 500
EDGE_LIST_HEADROOM_MS = 1500
COLLECTION_WIRE_ID = "0"
TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{8,64}", re.ASCII)
_NUMBER_RE = re.compile(r"[1-9][0-9]{0,18}", re.ASCII)
# Retry-After of a thumbnail still being made (503 not_ready); the edge forgets it sooner.
ARTWORK_RETRY_AFTER_S = 2
# What an artwork id may look like at all (the core checks what it names).
_ARTWORK_ID_RE = re.compile(r"[0-9a-f-]{1,64}", re.ASCII)
_RANGE_SPEC_RE = re.compile(r"(\d*)-(\d*)", re.ASCII)
_MAX_POSITION_DIGITS = 30  # a byte position this long is past the end of any file
_MAX_ERROR_CHARS = 300


class _BadRequest(Exception):
    """A malformed request (400)."""


class _NotFound(Exception):
    """An unknown track, token or artwork (404)."""


def _dumps(data: Any) -> bytes:
    try:
        text = json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)
        return text.encode("utf-8")
    except UnicodeEncodeError:
        # A lone surrogate slipped through: ASCII escapes keep the JSON valid.
        return json.dumps(data, separators=(",", ":"), default=str).encode("ascii")


def _json(data: Any, *, status: int = 200) -> web.Response:
    if isinstance(data, BaseModel):
        data = data.model_dump(mode="json")
    return web.Response(status=status, body=_dumps(data), content_type="application/json")


def _error(status: int, message: str) -> web.Response:
    return _json({"error": message[:_MAX_ERROR_CHARS]}, status=status)


def _short(exc: ValidationError) -> str:
    parts = [
        f"{'.'.join(str(p) for p in err.get('loc', ())) or 'body'}: {err.get('msg', 'invalid')}"
        for err in exc.errors(include_url=False, include_input=False, include_context=False)
    ]
    return "; ".join(parts) or "invalid body"


def parse_range(header: str | None, size: int) -> tuple[int, int] | str | None:
    """The inclusive ``(start, end)`` of a single ``bytes=`` range, clamped to the file;
    ``"unsatisfiable"`` when it starts at or past ``size`` (416); None for "send it all"
    (no header, another unit, several ranges, bad syntax: RFC 9110 allows a 200)."""
    if not header:
        return None
    unit, sep, spec = header.strip().partition("=")
    if not sep or unit.strip().lower() != "bytes":
        return None
    spec = spec.strip()
    if "," in spec:
        return None
    match = _RANGE_SPEC_RE.fullmatch(spec)
    if match is None:
        return None
    first, last = match.groups()
    if not first:
        if not last:
            return None
        suffix = _position(last)
        if suffix == 0:
            return "unsatisfiable"
        return max(0, size - suffix), size - 1
    start = _position(first)
    end = _position(last) if last else None
    if end is not None and end < start:
        return None  # an invalid range-spec makes the whole header void
    if start >= size:
        return "unsatisfiable"
    return start, size - 1 if end is None else min(end, size - 1)


def _position(digits: str) -> int:
    digits = digits.lstrip("0") or "0"
    if len(digits) > _MAX_POSITION_DIGITS:  # int() of thousands of digits is slow
        return 10**_MAX_POSITION_DIGITS
    return int(digits)


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


# --------------------------------------------------------------------------------------
# The change log behind /changes
# --------------------------------------------------------------------------------------


class ChangeLog:
    """The core's change batches, numbered. ``poll(since, timeout)`` answers at once with
    what came after ``since``, or waits up to ``timeout`` for something to come."""

    def __init__(self, *, keep: int = 1024) -> None:
        self.seq = 1
        self._entries: deque[tuple[int, ChangeBatch]] = deque(maxlen=max(1, keep))
        self._wakeup = asyncio.Event()
        self._closed = False

    def append(self, batch: ChangeBatch) -> None:
        if self._closed:
            return
        self.seq += 1
        self._entries.append((self.seq, batch))
        self._wake()

    def close(self) -> None:
        self._closed = True
        self._wake()

    def _wake(self) -> None:
        self._wakeup.set()
        self._wakeup = asyncio.Event()

    async def poll(self, since: int, timeout: float) -> tuple[int, list[BridgeChange]]:
        # 0 asks for the current seq; a since past it means the core restarted (the edge
        # then reloads everything); a closed log answers at once.
        if since <= 0 or since > self.seq or self._closed:
            return self.seq, []
        if since == self.seq:
            wakeup = self._wakeup
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(max(0.0, timeout)):
                    await wakeup.wait()
            if since >= self.seq:
                return self.seq, []
        return self.seq, self._since(since)

    def _since(self, since: int) -> list[BridgeChange]:
        batches = [batch for seq, batch in self._entries if seq > since]
        oldest = self._entries[0][0] if self._entries else self.seq + 1
        lost = oldest > since + 1  # the log dropped some: the edge must reload everything
        return to_changes(batches, reload=lost)


def to_changes(batches: list[ChangeBatch], *, reload: bool = False) -> list[BridgeChange]:
    """The bridge's change kinds for some core batches, coalesced: at most one of each."""
    merged = merge_batches(*batches)
    out: list[BridgeChange] = []
    if reload or merged.hierarchy_changed:
        out.append(BridgeChange(kind="hierarchy"))
    if merged.playlist_ids:
        out.append(BridgeChange(kind="content", playlist_ids=list(merged.playlist_ids)))
    numbers = [int(t) for t in merged.track_ids if _NUMBER_RE.fullmatch(t)]
    if numbers:
        out.append(BridgeChange(kind="tracks", numbers=numbers))
    return out


# --------------------------------------------------------------------------------------
# The server
# --------------------------------------------------------------------------------------


class BridgeServer:
    """docs/bridge-api.md over ``core``. ``start()`` binds (``port=0``: any free port)
    and returns the port; ``token`` is the bearer token the edge must send."""

    # Tunables; class attributes so tests can shorten them.
    backstop_grace_s: ClassVar[float] = 0.15  # past budget + this, answer without the core
    # /artwork answers from the thumbnail cache; a miss starts the fetch in the background
    # and answers 404 at once. The edge asks once per row of every list page past the
    # inline rows, so any wait here would multiply over a long list.
    artwork_wait_s: ClassVar[float] = 0.0
    shutdown_timeout_s: ClassVar[float] = 2.0
    inline_performance_s: ClassVar[float] = 0.5  # /track get_track: the stored write-back
    change_log_size: ClassVar[int] = 1024

    def __init__(
        self,
        core: CoreAPI,
        *,
        config: HubConfig,
        token: str | None = None,
        log: logging.Logger | None = None,
    ) -> None:
        self.token = token or secrets.token_urlsafe(32)
        self._expected = f"Bearer {self.token}".encode()
        # /admin/ (hub get): its own token, handed out through the run file only.
        self.admin_token = secrets.token_urlsafe(32)
        self._expected_admin = f"Bearer {self.admin_token}".encode()
        self._core = core
        self._config = config
        self._log = log or logging.getLogger(__name__)
        self._runner: web.AppRunner | None = None
        self._host = "127.0.0.1"
        self._port = 0
        self._changes = ChangeLog(keep=self.change_log_size)
        self._feed: ChangeSubscription | None = None
        self._pump: asyncio.Task[None] | None = None
        self._adopted: set[asyncio.Future[Any]] = set()

    @property
    def port(self) -> int:
        return self._port

    @property
    def url(self) -> str:
        """``http://127.0.0.1:<port>`` (``HUB_BRIDGE_URL``)."""
        host = f"[{self._host}]" if ":" in self._host else self._host
        return f"http://{host}:{self._port}"

    @property
    def seq(self) -> int:
        return self._changes.seq

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> int:
        if self._runner is not None:
            raise RuntimeError("bridge already started")
        if not _is_loopback(host):
            self._log.warning("the bridge is bound to %s, not loopback; the token guards it", host)
        self._feed = self._core.subscribe_changes()
        self._pump = asyncio.create_task(self._pump_changes(self._feed), name="bridge changes")
        app = self.create_app()
        runner = web.AppRunner(
            app,
            access_log=None,
            shutdown_timeout=self.shutdown_timeout_s,
            # A request the edge dropped cancels its handler (see the module docstring).
            handler_cancellation=True,
        )
        await runner.setup()
        try:
            site = web.TCPSite(runner, host, port)
            await site.start()
        except BaseException:
            await runner.cleanup()
            await self._stop_pump()
            raise
        self._runner = runner
        self._host = host
        self._port = int(runner.addresses[0][1])
        self._log.info("bridge listening on %s", self.url)
        return self._port

    async def stop(self) -> None:
        self._changes.close()  # long polls answer now
        runner, self._runner = self._runner, None
        if runner is not None:
            await runner.cleanup()
        await self._stop_pump()
        adopted = list(self._adopted)
        for task in adopted:
            task.cancel()
        if adopted:
            await asyncio.wait(adopted, timeout=self.shutdown_timeout_s)

    async def _stop_pump(self) -> None:
        feed, self._feed = self._feed, None
        if feed is not None:
            feed.close()
        pump, self._pump = self._pump, None
        if pump is not None and not pump.done():
            pump.cancel()
            await asyncio.wait({pump}, timeout=self.shutdown_timeout_s)

    async def _pump_changes(self, feed: ChangeSubscription) -> None:
        try:
            async for batch in feed:
                self._changes.append(batch)
        except Exception:
            self._log.exception("the change feed failed; /changes stops announcing changes")

    def create_app(self) -> web.Application:
        app = web.Application(middlewares=[self._middleware])
        add = app.router.add_route
        p = API_PREFIX
        add("GET", f"{p}/info", self._info)
        add("GET", f"{p}/playlists", self._playlists)
        add("POST", f"{p}/list", self._list)
        add("POST", f"{p}/search", self._search)
        add("POST", f"{p}/filters", self._filters)
        add("POST", f"{p}/track", self._track)
        add("POST", f"{p}/loading", self._loading)
        add("PUT", f"{p}/perf/{{number}}", self._perf_write)
        add("GET", f"{p}/perf/{{number}}", self._perf_read)
        add("PUT", f"{p}/analysis/{{number}}", self._analysis_write)
        app.router.add_get(f"{p}/media/{{token}}", self._media)  # GET and HEAD
        add("GET", f"{p}/artwork/{{artwork_id}}", self._artwork)
        add("GET", f"{p}/changes", self._changes_handler)
        add("GET", f"{p}/health", self._health)
        add("GET", f"{p}/admin/get", self._admin_lists)
        add("POST", f"{p}/admin/get", self._admin_get)
        add("POST", f"{p}/admin/get/remove", self._admin_remove)
        add("GET", f"{p}/admin/get/{{list_id}}", self._admin_progress)
        return app

    # -- plumbing ------------------------------------------------------------------------

    @web.middleware
    async def _middleware(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        started = time.perf_counter()
        resp = await self._handle(request, handler)
        self._log.debug(
            "bridge %s %s -> %d in %.1f ms",
            request.method,
            request.path,
            resp.status,
            (time.perf_counter() - started) * 1000,
        )
        return resp

    async def _handle(self, request: web.Request, handler: Handler) -> web.StreamResponse:
        got = request.headers.get(hdrs.AUTHORIZATION, "").encode("utf-8", "replace")
        admin = request.path.startswith(ADMIN_PREFIX)
        if not hmac.compare_digest(got, self._expected_admin if admin else self._expected):
            resp = _error(401, "missing or wrong bearer token")
            resp.headers[hdrs.WWW_AUTHENTICATE] = "Bearer"
            return resp
        if admin and not _is_loopback(request.remote or ""):
            return _error(403, "the admin endpoints answer loopback clients only")
        try:
            return await handler(request)
        except _BadRequest as exc:
            return _error(400, str(exc) or "malformed request")
        except (_NotFound, UnknownId) as exc:
            return _error(404, f"unknown {exc}" if str(exc) else "not found")
        except web.HTTPException as exc:  # the router's 404 and 405
            resp = _error(exc.status, exc.reason)
            if hdrs.ALLOW in exc.headers:
                resp.headers[hdrs.ALLOW] = exc.headers[hdrs.ALLOW]
            return resp
        except ConnectionError:
            # The edge left mid-answer; this placeholder is dropped on the closed socket.
            return web.Response(status=500)
        except Exception:
            self._log.exception("bridge %s %s failed", request.method, request.path)
            return _error(500, "core error")

    @staticmethod
    def _budget(request: web.Request) -> float | None:
        raw = request.headers.get(BUDGET_HEADER)
        if raw is None:
            return None
        try:
            ms = float(raw.strip())
        except ValueError:
            raise _BadRequest(f"{BUDGET_HEADER} must be milliseconds") from None
        if not math.isfinite(ms) or ms < 0:
            raise _BadRequest(f"{BUDGET_HEADER} must be a non-negative number")
        return min(ms / 1000, MAX_BUDGET_S)

    @staticmethod
    async def _body(request: web.Request, model: type[M]) -> M:
        raw = await request.read()
        if not raw.strip():
            raise _BadRequest("a JSON body is required")
        try:
            return model.model_validate_json(raw)
        except ValidationError as exc:
            raise _BadRequest(_short(exc)) from None

    async def _within(
        self,
        budget: float | None,
        call: Awaitable[T],
        fallback: T,
        *,
        what: str,
        grace: float | None = None,
        cancel: bool = False,
        late: Callable[[T], None] | None = None,
    ) -> T:
        """``await call``, or ``fallback`` once ``budget`` plus a small grace has passed;
        the call then finishes in the background (its results land in the caches) and
        ``late(result)`` runs when it does. When the edge drops the request the call
        finishes in the background too, unless ``cancel``: then it is cancelled."""
        task: asyncio.Future[T] = asyncio.ensure_future(call)
        timeout = (
            None if budget is None else budget + (self.backstop_grace_s if grace is None else grace)
        )
        try:
            done, _ = await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            if cancel:
                task.cancel()
            else:
                self._adopt(task, what, late)
            raise
        if done:
            return task.result()
        self._log.warning("%s overran its %.2f s budget; answered without it", what, budget)
        self._adopt(task, what, late)
        return fallback

    async def _shielded(self, call: Awaitable[T], *, what: str) -> T:
        """``await call``; a dropped request leaves it running to the end."""
        task: asyncio.Future[T] = asyncio.ensure_future(call)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            self._adopt(task, what)
            raise

    def _adopt(
        self, task: asyncio.Future[Any], what: str, late: Callable[[Any], None] | None = None
    ) -> None:
        if task.done():
            return
        self._adopted.add(task)

        def done(t: asyncio.Future[Any]) -> None:
            self._adopted.discard(t)
            if t.cancelled():
                return
            if t.exception() is not None:
                self._log.warning("%s failed after its answer", what, exc_info=t.exception())
            elif late is not None:
                try:
                    late(t.result())
                except Exception:
                    self._log.exception("%s: announcing the late answer failed", what)

        task.add_done_callback(done)

    # -- endpoints -----------------------------------------------------------------------

    async def _info(self, request: web.Request) -> web.Response:
        libraries = await self._core.libraries()
        name = libraries[0].title if libraries else self._config.server.display_name
        return _json(
            InfoResponse(
                library_uuid=await self._core.library_uuid(), name=name, version=__version__
            )
        )

    async def _playlists(self, request: web.Request) -> web.Response:
        tree = await self._core.library_tree(None)
        return _json(PlaylistsResponse(playlists=[bridge_playlist(node) for node in tree]))

    async def _list(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        req = await self._body(request, ListRequest)
        playlist_id = req.id or COLLECTION_WIRE_ID

        def landed(views: list[Any]) -> None:
            # Answered empty, or the edge left: once the list has tracks, players showing
            # it fetch it again.
            if views:
                self._changes.append(ChangeBatch(playlist_ids=(playlist_id,)))

        views = await self._within(
            budget,
            self._core.list_tracks(req.id, budget_s=budget),
            [],
            what=f"list {req.id!r}",
            late=landed,
        )
        return _json(TracksResponse(tracks=bridge_tracks(views)))

    async def _search(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        req = await self._body(request, SearchRequest)
        filters, sorts = self._query(req)
        views = await self._within(
            budget,
            self._core.search(req.text, filters=filters, sort=sorts, budget_s=budget),
            [],
            what="search",
            cancel=True,  # superseded by the player's next keystroke
        )
        return _json(TracksResponse(tracks=bridge_tracks(views)))

    def _query(self, req: SearchRequest) -> tuple[list[TrackFilter], list[SortSpec]]:
        filters: list[TrackFilter] = []
        for spec in req.filters:
            field = filter_field(spec.column)
            if field is None:
                # Engine filters only genre, artist, album, BPM and key; the rest would
                # need values the core does not keep.
                self._log.debug("ignoring a filter on %r", spec.column)
                continue
            filters.append(TrackFilter(field=field, values=list(spec.values)))
        sorts: list[SortSpec] = []
        for item in req.sorts:
            name = sort_field(item.column)
            if name is not None:
                sorts.append(SortSpec(field=name, descending=item.desc))
        return filters, sorts

    async def _filters(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        req = await self._body(request, SearchRequest)
        try:
            # The backstop fires at the budget itself: the edge gives up soon after.
            options = await self._within(
                budget,
                self._core.search_filters(req.text or None, budget_s=budget),
                SearchFilterOptions(),
                what="search filters",
                grace=0.0,
                cancel=True,
            )
        except Exception:
            # Never an error: the player would show the whole search as one.
            self._log.exception("search filters failed; answering empty lists")
            options = SearchFilterOptions()
        return _json(bridge_filters(options))

    async def _track(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        req = await self._body(request, TrackRequest)
        # Shielded: a GetTrack miss queues the track as Wanted even when the edge left.
        detail = await self._shielded(
            self._core.track_detail(
                str(req.number), resolve=req.purpose == "get_track", budget_s=budget
            ),
            what="track",
        )
        body = TrackResponse(track=bridge_track(detail.track, detail.media)).model_dump(mode="json")
        if req.purpose == "get_track" and detail.media is not None:
            # What players wrote back for exactly this audio, so loading costs no extra call.
            body["performance"] = await self._inline_performance(req.number, detail.media.token)
        return _json(body)

    # -- player write-back (hub/bridge/perf.py, core/performance.py) ----------------------

    def _write_back_number(self, request: web.Request) -> str:
        number = request.match_info["number"]
        if _NUMBER_RE.fullmatch(number) is None:
            raise _NotFound("track")
        if not self._config.edge.write_back:
            raise _NotFound("track (write-back is off)")
        return number

    async def _inline_performance(self, number: int, token: str) -> dict[str, Any] | None:
        """Never fails a GetTrack: any trouble answers no performance data."""
        try:
            async with asyncio.timeout(self.inline_performance_s):
                stored = await self._core.read_performance(str(number), token=token)
        except Exception:
            self._log.warning("write-back: no performance data for %s (lookup failed)", number)
            return None
        return bridge_performance(stored)

    async def _perf_write(self, request: web.Request) -> web.Response:
        number = self._write_back_number(request)
        req = await self._body(request, PerformanceWrite)
        try:
            update = req.update()
        except ValueError as exc:
            raise _BadRequest(str(exc)) from None
        # Shielded: a player's write is stored even when the edge gives up on it.
        result = await self._shielded(
            self._core.write_performance(
                number, update, token=req.token or None, peer=req.peer or None
            ),
            what="performance write",
        )
        return _json(write_answer(result))

    async def _analysis_write(self, request: web.Request) -> web.Response:
        number = self._write_back_number(request)
        req = await self._body(request, AnalysisWrite)
        result = await self._shielded(
            self._core.write_analysis(
                number, bpm=req.bpm, key=req.key, token=req.token or None, peer=req.peer or None
            ),
            what="analysis write",
        )
        return _json(analysis_answer(result))

    async def _perf_read(self, request: web.Request) -> web.Response:
        number = request.match_info["number"]
        if _NUMBER_RE.fullmatch(number) is None:
            raise _NotFound("track")
        token = request.query.get("token", "").strip() or None
        if token is not None and TOKEN_RE.fullmatch(token) is None:
            raise _BadRequest("token must be a media token")
        stored = await self._core.read_performance(number, token=token)
        return _json({"performance": bridge_performance(stored)})

    async def _loading(self, request: web.Request) -> web.Response:
        req = await self._body(request, LoadingRequest)
        await self._shielded(
            self._core.track_loading(str(req.number), peer=req.peer or None), what="loading"
        )
        return web.Response(status=204)

    async def _artwork(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        artwork_id = request.match_info["artwork_id"]
        if not _ARTWORK_ID_RE.fullmatch(artwork_id):
            raise _NotFound("artwork")
        wait = self.artwork_wait_s if budget is None else min(budget, self.artwork_wait_s)
        try:
            data = await self._core.artwork_by_id(artwork_id, budget_s=wait)
        except ArtworkNotReady:
            response = _json({"error": "artwork not ready yet", "code": "not_ready"}, status=503)
            response.headers["Retry-After"] = str(ARTWORK_RETRY_AFTER_S)
            return response
        if not data:
            raise _NotFound("artwork")
        return web.Response(body=data, content_type="image/jpeg")

    async def _changes_handler(self, request: web.Request) -> web.Response:
        budget = self._budget(request)
        raw = request.query.get("since", "0").strip() or "0"
        if not (raw.isascii() and raw.isdigit()) or len(raw) > 18:
            raise _BadRequest("since must be a sequence number")
        timeout = LONG_POLL_S if budget is None else min(LONG_POLL_S, budget)
        seq, changes = await self._changes.poll(int(raw), timeout)
        return _json(ChangesResponse(seq=seq, changes=changes))

    async def _health(self, request: web.Request) -> web.Response:
        return _json(await self._core.health())

    # -- admin: hub get ------------------------------------------------------------------

    def _downloads(self) -> DownloadManager:
        downloads = getattr(self._core, "downloads", None)
        if not isinstance(downloads, DownloadManager):
            raise _NotFound("downloads (this core has none)")
        return downloads

    async def _admin_lists(self, request: web.Request) -> web.Response:
        lists = await self._downloads().lists()
        return _json({"lists": [item.model_dump(mode="json") for item in lists]})

    async def _admin_get(self, request: web.Request) -> web.Response:
        req = await self._body(request, AdminGetRequest)
        # Reading the links can take a while; a client that leaves does not undo it.
        result = await self._shielded(
            self._downloads().get(req.urls, name=req.name, dry_run=req.dry_run),
            what="hub get",
        )
        return _json(result)

    async def _admin_progress(self, request: web.Request) -> web.Response:
        raw = request.match_info["list_id"]
        if _NUMBER_RE.fullmatch(raw) is None:
            raise _BadRequest("the list id must be a number")
        since_raw = request.query.get("since", "0").strip() or "0"
        if not (since_raw.isascii() and since_raw.isdigit()) or len(since_raw) > 18:
            raise _BadRequest("since must be a sequence number")
        try:
            wait = float(request.query.get("wait", str(LONG_POLL_S)))
        except ValueError:
            raise _BadRequest("wait must be seconds") from None
        wait = min(max(wait, 0.0), LONG_POLL_S) if math.isfinite(wait) else LONG_POLL_S
        progress = await self._downloads().progress(int(raw), int(since_raw), timeout=wait)
        if progress is None:
            raise _NotFound(f"list {raw}")
        return _json(progress)

    async def _admin_remove(self, request: web.Request) -> web.Response:
        req = await self._body(request, AdminRemoveRequest)
        removed = await self._downloads().remove(req.name)
        if removed is None:
            raise _NotFound(f"list {req.name!r}")
        return _json({"removed": removed.model_dump(mode="json")})

    # -- media ---------------------------------------------------------------------------

    async def _media(self, request: web.Request) -> web.StreamResponse:
        token = request.match_info["token"]
        if TOKEN_RE.fullmatch(token) is None:
            raise _NotFound("token")
        source = await self._core.open_blob(token)
        if source is None:
            raise _NotFound("token")
        size = source.size
        byte_range = parse_range(request.headers.get(hdrs.RANGE), size)
        if isinstance(byte_range, str):
            return web.Response(
                status=416,
                headers={hdrs.CONTENT_RANGE: f"bytes */{size}", hdrs.ACCEPT_RANGES: "bytes"},
            )
        start, end = (0, size - 1) if byte_range is None else byte_range
        headers = {hdrs.CONTENT_TYPE: source.mime, hdrs.ACCEPT_RANGES: "bytes"}
        if byte_range is not None:
            headers[hdrs.CONTENT_RANGE] = f"bytes {start}-{end}/{size}"
        resp = web.StreamResponse(status=200 if byte_range is None else 206, headers=headers)
        resp.content_length = end - start + 1
        if request.method == hdrs.METH_HEAD:
            with contextlib.suppress(ConnectionError):
                await resp.prepare(request)
                await resp.write_eof()
            return resp
        return await self._stream(request, resp, source, start, end, token)

    async def _stream(
        self,
        request: web.Request,
        resp: web.StreamResponse,
        source: AudioSource,
        start: int,
        end: int,
        token: str,
    ) -> web.StreamResponse:
        """Stream ``start..end``. The headers go out at once: the edge waits for them under
        a short budget, while a source still being acquired may take its time for the
        first bytes. A source that breaks or ends early aborts the connection, so the edge
        never mistakes a short body for the file it was promised (it resumes from the
        bytes it has)."""
        want = end - start + 1
        sent = 0
        try:
            await resp.prepare(request)
        except ConnectionError:
            return resp
        chunks: AsyncIterator[bytes] = source.open_range(start, end)
        try:
            while sent < want:
                try:
                    chunk = await anext(chunks, None)
                except Exception as exc:
                    level = logging.WARNING if isinstance(exc, SourceChanged | OSError) else None
                    self._log.log(
                        level or logging.ERROR,
                        "media %s: the source failed after %d of %d bytes (%s); aborting",
                        token,
                        sent,
                        want,
                        exc,
                        exc_info=level is None,
                    )
                    _abort(request)
                    return resp
                if chunk is None:
                    break
                piece = chunk[: want - sent]  # never past Content-Length
                if piece:
                    try:
                        await resp.write(piece)
                    except ConnectionError:
                        self._log.debug("media %s: the edge left after %d bytes", token, sent)
                        return resp
                    sent += len(piece)
            if sent < want:
                self._log.warning(
                    "media %s: the source ended after %d of %d bytes; aborting", token, sent, want
                )
                _abort(request)
                return resp
            with contextlib.suppress(ConnectionError):
                await resp.write_eof()
            return resp
        finally:
            aclose = getattr(chunks, "aclose", None)
            if aclose is not None:
                with contextlib.suppress(Exception):
                    await aclose()


def _abort(request: web.BaseRequest) -> None:
    transport = request.transport
    if transport is not None:
        transport.abort()


def edge_caps(config: HubConfig) -> str:
    """``HUB_EDGE_CAPS_MS``: the budgets hub-edge sends for /search, /filters and /list,
    the core's own deadlines plus room for the rows. The core waits for providers only
    until its deadline; the edge waits no longer than needed for the answer."""
    search = max(0, config.search.deadline_ms) + EDGE_SEARCH_HEADROOM_MS
    browse = max(0, config.browse.deadline_ms)
    return f"search={search},filters={browse + EDGE_SEARCH_HEADROOM_MS},list={browse + EDGE_LIST_HEADROOM_MS}"


def edge_environment(
    bridge: BridgeServer,
    config: HubConfig,
    *,
    edge_id: str,
    version: str | None = None,
    ports: str | None = None,
    log_format: str = "json",
    base: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """The environment ``hub run`` starts ``hub-edge`` with (docs/bridge-api.md, process
    contract). ``edge_id`` is the announced source UUID (the core's ``library_uuid()``),
    ``ports`` the test-only ``grpc,http,discovery`` override."""
    env = dict(base or {})
    server = config.server
    env.update(
        HUB_BRIDGE_URL=bridge.url,
        HUB_BRIDGE_TOKEN=bridge.token,
        HUB_EDGE_NAME=server.display_name,
        HUB_EDGE_ID=edge_id,
        HUB_EDGE_VERSION=version or config.eaas.software_version,
        HUB_EDGE_BIND="" if server.bind_ip is None else str(server.bind_ip),
        HUB_EDGE_ALLOW=",".join(str(net) for net in server.allow_clients),
        HUB_EDGE_LOG=log_format,
        HUB_EDGE_CAPS_MS=edge_caps(config),
        HUB_EDGE_WRITE_BACK="1" if config.edge.write_back else "0",
    )
    if ports is not None:
        env["HUB_EDGE_PORTS"] = ports
    return env
