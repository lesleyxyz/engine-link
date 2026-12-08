"""Beatport discovery provider: catalog search, the Top 100s and charts through API v4 with
the user's own Beatport account (see ``auth.py`` for the login, ``api.py`` for what was
verified against the live API, ``mapping.py`` for the field mapping).

Discovery only: no track is playable and no audio or sample URL is kept. Tree:

- ``my-playlists``    folder: the user's own Beatport playlists (``playlist:<id>``), only
                      while logged in (``my_playlists``)
- ``top100``          playlist: Beatport's overall Top 100
- ``genres``          folder: one playlist per genre (``genre:<id>``), its Top 100
- ``charts``          folder: the newest charts (``chart:<id>``, "NAME — CURATOR")

My Playlists is cached like the charts (``TRACK_LIST_TTL_S``) and re-read in the background
every ``my_playlists_refresh_s``: when a playlist was added, removed, renamed or edited
(Beatport's ``updated_date``), or the login came or went, ``ctx.notify_changed()`` drops
the cached pages and the tree is rebuilt.

``list_from_url`` reads a www.beatport.com link for ``hub get`` (``urls.py``): a chart, a
release, a track, or a playlist (the user's own, else a public one).

Missing credentials never fail ``start()``: the provider reports itself degraded ("not
logged in") and calls raise ``AuthExpired``, so the core keeps serving its cache. A login
or token refresh at startup runs in the background.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, ClassVar, Literal, TypeVar

from pydantic import Field

from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    Node,
    NodePage,
    PageRequest,
    ProviderHealth,
    SearchPage,
    SearchQuery,
    SourceList,
    Track,
    TrackFilter,
)
from hub.core.text import normalize_query, sanitize
from hub.providers.base import (
    AuthExpired,
    BaseProvider,
    NotFound,
    ProviderConfig,
    ProviderContext,
    ProviderError,
    ProviderUnavailable,
)
from hub.providers.beatport.api import BeatportApi
from hub.providers.beatport.auth import BeatportAuth
from hub.providers.beatport.mapping import (
    GenreInfo,
    MappingError,
    beatport_key_name,
    map_track,
    map_tracks,
    parse_chart,
    parse_genres,
)
from hub.providers.beatport.urls import BeatportLink, parse_beatport_url

T = TypeVar("T")

TOP100_KEY = "top100"
GENRES_KEY = "genres"
CHARTS_KEY = "charts"
MY_PLAYLISTS_KEY = "my-playlists"
GENRE_PREFIX = "genre:"
CHART_PREFIX = "chart:"
PLAYLIST_PREFIX = "playlist:"
MY_PLAYLISTS_TITLE = "My Playlists"

TRACK_LIST_TTL_S = 6 * 3600.0  # Top 100s, charts and the chart list
GENRE_LIST_TTL_S = 24 * 3600.0
GENRES_CACHE_KEY = "genres"
# What My Playlists last showed: [[id, name, track_count, updated_date], ...].
MY_PLAYLISTS_CACHE_KEY = "my-playlists"
STATE_TTL_S = 10 * 365 * 24 * 3600.0  # provider state, not a cache: keep it
MY_PLAYLISTS_FIRST_CHECK_S = 60.0  # the first background check after start

_ID_RE = re.compile(r"[0-9]{1,15}")
# beets-beatport4 strips non-word characters from queries ('!' and '-' can make Beatport
# return nothing); apostrophes inside words are kept here ("Don't").
_QUERY_JUNK_RE = re.compile(r"(?:[^\w']|(?<!\w)'|'(?!\w))+")


class BeatportConfig(ProviderConfig):
    """``[providers.beatport]``. Credentials and tokens live in the secrets store."""

    auth: Literal["password", "pasted-token"] = "password"
    per_page: int = Field(default=50, ge=1, le=200)  # search results asked of Beatport
    charts_limit: int = Field(default=30, ge=1, le=200)  # charts listed under "Charts"
    genres: list[str] = Field(default_factory=list)  # names, slugs or ids; empty = all
    image_size: int = Field(default=200, ge=0, le=2000)  # cover thumbnail px; 0 = original
    # The docs page's public client id is scraped; set this only if scraping breaks.
    client_id: str | None = None
    # "My Playlists": your own Beatport playlists, while logged in.
    my_playlists: bool = True
    # How often My Playlists is re-read in the background (0: only when its cache expires).
    my_playlists_refresh_s: int = Field(default=900, ge=0)


def clean_query(text: str) -> str:
    return " ".join(_QUERY_JUNK_RE.sub(" ", sanitize(text)).split())


class BeatportProvider(BaseProvider):
    id: ClassVar[str] = "beatport"
    title: ClassVar[str] = "Beatport"
    tag: ClassVar[str | None] = "BP"
    capabilities: ClassVar[frozenset[Capability]] = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    config_model: ClassVar[type[ProviderConfig]] = BeatportConfig
    default_rate_limit_per_s: ClassVar[float | None] = 2.0
    default_timeout_s: ClassVar[float] = 8.0

    def __init__(self) -> None:
        super().__init__()
        self._settings = BeatportConfig()
        self._auth: BeatportAuth | None = None
        self._api: BeatportApi | None = None
        self._startup: asyncio.Task[None] | None = None
        self._refresher: asyncio.Task[None] | None = None
        self._last_error: str | None = None
        # Whether the last browse_roots() listed My Playlists (None: not asked yet).
        self._listed_my_playlists: bool | None = None

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        config = ctx.config
        self._settings = (
            config
            if isinstance(config, BeatportConfig)
            else BeatportConfig.model_validate(config or {})
        )
        timeout_s = self._settings.timeout_s or self.default_timeout_s
        self._auth = BeatportAuth(
            ctx.secrets,
            ctx.http,
            clock=ctx.clock,
            log=ctx.log,
            mode=self._settings.auth,
            cache=ctx.cache,
            client_id=self._settings.client_id,
        )
        self._api = BeatportApi(ctx.http, self._auth, timeout_s=timeout_s, log=ctx.log)
        # Log in (or refresh) in the background: start() must return quickly.
        self._startup = asyncio.create_task(self._warm_up(), name="beatport-startup")
        if self._settings.my_playlists and self._settings.my_playlists_refresh_s > 0:
            self._refresher = asyncio.create_task(
                self._my_playlists_loop(), name="beatport-my-playlists"
            )

    async def stop(self) -> None:
        tasks = [t for t in (self._startup, self._refresher) if t is not None and not t.done()]
        self._startup = self._refresher = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)
        if self._auth is not None:
            await self._auth.close()

    async def wait_started(self) -> None:
        """Wait for the background startup login to finish (tests, CLI)."""
        task = self._startup
        if task is not None and not task.done():
            await asyncio.wait({task})

    async def _warm_up(self) -> None:
        try:
            await self.auth.prepare()
        except ProviderError as exc:
            self.ctx.log.warning("Beatport is not logged in: %s", exc)
            return
        except Exception as exc:  # never let a startup bug escape the background task
            self.ctx.log.warning("Beatport startup login failed (%s)", type(exc).__name__)
            return
        logged_in, reason = await self.auth.status()
        if not logged_in:
            hint = (
                "paste a token with the Beatport login command"
                if self._settings.auth == "pasted-token"
                else "set BEATPORT_USERNAME and BEATPORT_PASSWORD or run the Beatport login command"
            )
            self.ctx.log.info("Beatport: %s; %s", reason or "not logged in", hint)

    @property
    def auth(self) -> BeatportAuth:
        if self._auth is None:
            raise RuntimeError("Beatport provider used before start()")
        return self._auth

    @property
    def api(self) -> BeatportApi:
        if self._api is None:
            raise RuntimeError("Beatport provider used before start()")
        return self._api

    async def health(self) -> ProviderHealth:
        now = self.ctx.clock.now()
        logged_in, reason = await self.auth.status()
        if not logged_in:
            return ProviderHealth(
                status=HealthStatus.DEGRADED, reason=reason or "not logged in", checked_at=now
            )
        if self._last_error is not None:
            return ProviderHealth(
                status=HealthStatus.DEGRADED,
                reason=f"last API error: {self._last_error}",
                checked_at=now,
            )
        return ProviderHealth(status=HealthStatus.OK, checked_at=now)

    async def _run(self, call: Callable[[], Awaitable[T]]) -> T:
        """Run an API call, remembering the last API error for ``health()``."""
        try:
            result = await call()
        except (NotFound, AuthExpired):
            raise  # not an API outage; auth problems show through auth.status()
        except ProviderError as exc:
            self._last_error = str(exc) or type(exc).__name__
            raise
        self._last_error = None
        return result

    # -- search --------------------------------------------------------------------------

    async def search(self, q: SearchQuery) -> SearchPage:
        text = clean_query(q.text)
        if not text:
            return SearchPage(tracks=[], total=0)
        per_page = max(1, min(q.limit, self._settings.per_page))
        filters = await self._search_filters(q.filters)
        page = await self._run(lambda: self.api.search_tracks(text, per_page, filters))
        tracks = map_tracks(page.items, image_size=self._settings.image_size, log=self.ctx.log)
        return SearchPage(tracks=tracks[:per_page], total=page.total)

    async def _search_filters(self, filters: Sequence[TrackFilter]) -> dict[str, str]:
        """Engine's filters as Beatport track filters, where Beatport takes them: one value
        per field only (Beatport has no OR within a field); the core filters the rest."""
        params: dict[str, str] = {}
        for item in filters:
            values = [v for v in (sanitize(value) for value in item.values) if v]
            if len(values) != 1:
                continue
            value = values[0]
            if item.field == "genre":
                genre = await self._cached_genre(value)
                if genre is not None:
                    params["genre_id"] = genre.id
                else:
                    params["genre_name"] = value
            elif item.field == "artist":
                params["artist_name"] = value
            elif item.field == "album":
                params["release_name"] = value
            elif item.field == "bpm":
                try:
                    bpm = round(float(value))
                except ValueError:
                    continue
                if 0 < bpm < 1000:
                    params["bpm"] = str(bpm)
            elif item.field == "key":
                key_name = beatport_key_name(value)
                if key_name is not None:
                    params["key_name"] = key_name
        return params

    # -- browse --------------------------------------------------------------------------

    async def browse_roots(self) -> list[Node]:
        mine: list[Node] = []
        if self._settings.my_playlists:
            logged_in, _reason = await self.auth.status()
            self._listed_my_playlists = logged_in
            if logged_in:
                mine.append(
                    Node(
                        provider=self.id,
                        key=MY_PLAYLISTS_KEY,
                        title=MY_PLAYLISTS_TITLE,
                        kind="folder",
                        has_children=True,
                    )
                )
        return [
            *mine,
            Node(
                provider=self.id, key=TOP100_KEY, title="Top 100", kind="playlist", track_count=100
            ),
            Node(
                provider=self.id, key=GENRES_KEY, title="Genres", kind="folder", has_children=True
            ),
            Node(
                provider=self.id, key=CHARTS_KEY, title="Charts", kind="folder", has_children=True
            ),
        ]

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        if node_key == TOP100_KEY:
            return await self._track_list(self.api.top100, page)
        if node_key == GENRES_KEY:
            return NodePage(nodes=await self._genre_nodes(), cache_ttl_s=GENRE_LIST_TTL_S)
        if node_key == CHARTS_KEY:
            return NodePage(nodes=await self._chart_nodes(), cache_ttl_s=TRACK_LIST_TTL_S)
        if node_key == MY_PLAYLISTS_KEY and self._settings.my_playlists:
            return NodePage(nodes=await self._my_playlist_nodes(), cache_ttl_s=TRACK_LIST_TTL_S)
        if node_key.startswith(PLAYLIST_PREFIX) and self._settings.my_playlists:
            playlist_id = node_key.removeprefix(PLAYLIST_PREFIX)
            if _ID_RE.fullmatch(playlist_id):
                return await self._track_list(
                    lambda: self.api.playlist_tracks(playlist_id, own=True), page
                )
        if node_key.startswith(GENRE_PREFIX):
            genre_id = node_key.removeprefix(GENRE_PREFIX)
            if _ID_RE.fullmatch(genre_id):
                return await self._track_list(lambda: self.api.genre_top100(genre_id), page)
        if node_key.startswith(CHART_PREFIX):
            chart_id = node_key.removeprefix(CHART_PREFIX)
            if _ID_RE.fullmatch(chart_id):
                return await self._track_list(lambda: self.api.chart_tracks(chart_id), page)
        raise NotFound(f"unknown Beatport node {node_key!r}")

    async def _track_list(
        self, fetch: Callable[[], Awaitable[list[dict[str, Any]]]], page: PageRequest
    ) -> NodePage:
        items = await self._run(fetch)
        tracks = map_tracks(items, image_size=self._settings.image_size, log=self.ctx.log)
        start = max(page.offset, 0)
        end = start + max(page.limit, 0)
        return NodePage(
            tracks=tracks[start:end],
            total_tracks=len(tracks),
            next_offset=end if start < end < len(tracks) else None,  # only when it advances
            cache_ttl_s=TRACK_LIST_TTL_S,
        )

    async def _genres(self) -> list[GenreInfo]:
        cached = await self._cached_genres()
        if cached is not None:
            return cached
        genres = parse_genres(await self._run(self.api.genres))
        if not genres:
            raise ProviderUnavailable("Beatport returned no genres")
        await self.ctx.cache.set(
            GENRES_CACHE_KEY, [g.to_json() for g in genres], ttl_s=GENRE_LIST_TTL_S
        )
        return genres

    async def _cached_genres(self) -> list[GenreInfo] | None:
        cached = await self.ctx.cache.get(GENRES_CACHE_KEY)
        if not isinstance(cached, list):
            return None
        genres = [g for g in (GenreInfo.from_json(item) for item in cached) if g is not None]
        return genres or None

    async def _cached_genre(self, name: str) -> GenreInfo | None:
        wanted = normalize_query(name)
        for genre in await self._cached_genres() or []:
            if normalize_query(genre.name) == wanted:
                return genre
        return None

    async def _genre_nodes(self) -> list[Node]:
        genres = select_genres(await self._genres(), self._settings.genres, log=self.ctx.log)
        return [
            Node(
                provider=self.id,
                key=f"{GENRE_PREFIX}{genre.id}",
                title=genre.name,
                kind="playlist",
                track_count=100,
            )
            for genre in genres
        ]

    async def _chart_nodes(self) -> list[Node]:
        limit = self._settings.charts_limit
        nodes: list[Node] = []
        seen: set[str] = set()
        for item in await self._run(lambda: self.api.charts(limit)):
            try:
                chart = parse_chart(item)
            except MappingError:
                continue
            if chart.id in seen:
                continue
            seen.add(chart.id)
            nodes.append(
                Node(
                    provider=self.id,
                    key=f"{CHART_PREFIX}{chart.id}",
                    title=chart.title,
                    kind="playlist",
                    track_count=chart.track_count,
                )
            )
        return nodes[:limit]

    # -- My Playlists ----------------------------------------------------------------------

    async def _my_playlists(self) -> list[list[Any]]:
        """The user's playlists as ``[id, name, track_count, updated_date]``, in Beatport's
        order, remembered for the background check."""
        summary: list[list[Any]] = []
        seen: set[str] = set()
        for item in await self._run(self.api.my_playlists):
            playlist_id = str(item.get("id") or "")
            raw_name = item.get("name")
            name = sanitize(raw_name if isinstance(raw_name, str) else "")
            count = item.get("track_count")
            if not _ID_RE.fullmatch(playlist_id) or playlist_id in seen:
                continue
            seen.add(playlist_id)
            summary.append(
                [
                    playlist_id,
                    name or f"Playlist {playlist_id}",
                    count if isinstance(count, int) and not isinstance(count, bool) else None,
                    str(item.get("updated_date") or ""),
                ]
            )
        try:
            await self.ctx.cache.set(MY_PLAYLISTS_CACHE_KEY, summary, ttl_s=STATE_TTL_S)
        except Exception:
            self.ctx.log.debug("beatport: could not remember My Playlists", exc_info=True)
        return summary

    async def _my_playlist_nodes(self) -> list[Node]:
        return [
            Node(
                provider=self.id,
                key=f"{PLAYLIST_PREFIX}{playlist_id}",
                title=name,
                kind="playlist",
                track_count=count,
            )
            for playlist_id, name, count, _updated in await self._my_playlists()
        ]

    async def refresh_my_playlists(self) -> bool:
        """Re-read My Playlists; when they changed since they were last read, or the login
        came or went since the tree last listed them, call ``ctx.notify_changed()`` (the
        core drops the cached pages and rebuilds the tree) and return True."""
        logged_in, _reason = await self.auth.status()
        shown = self._listed_my_playlists
        changed = shown is not None and shown != logged_in
        if logged_in:
            try:
                before = await self.ctx.cache.get(MY_PLAYLISTS_CACHE_KEY)
            except Exception:
                before = None
            after = await self._my_playlists()
            changed = changed or (before is not None and before != after)
        if changed and self.ctx.notify_changed is not None:
            self.ctx.log.info("beatport: My Playlists changed; refreshing the tree")
            self.ctx.notify_changed()
        return changed

    async def _my_playlists_loop(self) -> None:
        interval = float(self._settings.my_playlists_refresh_s)
        await asyncio.sleep(min(interval, MY_PLAYLISTS_FIRST_CHECK_S))
        while True:
            try:
                await self.refresh_my_playlists()
            except ProviderError as exc:
                self.ctx.log.debug("beatport: My Playlists not refreshed: %s", exc)
            except Exception:
                self.ctx.log.warning("beatport: My Playlists refresh failed", exc_info=True)
            await asyncio.sleep(interval)

    # -- links (hub get) -----------------------------------------------------------------

    @staticmethod
    def parse_url(url: str) -> BeatportLink | None:
        """The chart, release, track or playlist a www.beatport.com link names."""
        return parse_beatport_url(url)

    async def list_from_url(self, url: str) -> SourceList:
        """The tracks behind a Beatport link, in Beatport's order (``hub get``)."""
        link = parse_beatport_url(url)
        if link is None:
            raise NotFound("not a Beatport chart, release, track or playlist link")
        items: list[dict[str, Any]]
        if link.kind == "track":
            track = await self.lookup(link.id)
            if track is None:
                raise NotFound(f"Beatport has no track {link.id}")
            return SourceList(
                provider=self.id,
                kind=link.kind,
                key=link.key,
                title=_track_title(track),
                url=url,
                tracks=[track],
            )
        if link.kind == "chart":
            data = await self._run(lambda: self.api.chart(link.id))
            if data is None:
                raise NotFound(f"Beatport has no chart {link.id}")
            try:
                title = parse_chart(data).title
            except MappingError:
                title = f"Chart {link.id}"
            items = await self._run(lambda: self.api.chart_tracks(link.id))
        elif link.kind == "release":
            data = await self._run(lambda: self.api.release(link.id))
            if data is None:
                raise NotFound(f"Beatport has no release {link.id}")
            title = _release_title(data) or f"Release {link.id}"
            items = await self._run(lambda: self.api.release_tracks(link.id))
        else:
            found = await self._run(lambda: self.api.playlist(link.id))
            if found is None:
                raise NotFound(f"Beatport playlist {link.id} is not yours and not public")
            data, own = found
            raw_name = data.get("name")
            title = sanitize(raw_name if isinstance(raw_name, str) else "")
            title = title or f"Playlist {link.id}"
            items = await self._run(lambda: self.api.playlist_tracks(link.id, own=own))
        tracks = map_tracks(items, image_size=self._settings.image_size, log=self.ctx.log)
        return SourceList(
            provider=self.id, kind=link.kind, key=link.key, title=title, url=url, tracks=tracks
        )

    # -- lookup and artwork --------------------------------------------------------------

    async def tracks_by_isrc(self, isrc: str) -> list[Track]:
        """The Beatport tracks of the recording ``isrc`` (one per release it is on), for
        the beatportdl resolver's ISRC matching. Only tracks whose own ISRC is ``isrc``
        count. The catalog's ISRC filter first; when that finds none, a search for the
        ISRC. Same login, rate limit and error handling as every other call."""
        code = isrc.replace("-", "").replace(" ", "").strip().upper()
        if not code:
            return []
        found = await self._run(lambda: self.api.tracks_by_isrc(code))
        tracks = _with_isrc(
            map_tracks(found, image_size=self._settings.image_size, log=self.ctx.log), code
        )
        if tracks:
            return tracks
        page = await self._run(lambda: self.api.search_tracks(code, self._settings.per_page))
        return _with_isrc(
            map_tracks(page.items, image_size=self._settings.image_size, log=self.ctx.log), code
        )

    async def lookup(self, track_key: str) -> Track | None:
        if not _ID_RE.fullmatch(track_key):
            return None
        data = await self._run(lambda: self.api.track(track_key))
        if data is None:
            return None
        try:
            return map_track(data, image_size=self._settings.image_size)
        except MappingError as exc:
            raise ProviderUnavailable(f"unreadable Beatport track {track_key}: {exc}") from None

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        # Image CDN trouble must not count against the catalog API's health.
        if not ref.url:
            return None
        try:
            return await self.api.image(ref.url)
        except ProviderError as exc:
            self.ctx.log.debug("Beatport artwork %s unavailable: %s", ref.key, exc)
            return None


def _track_title(track: Track) -> str:
    """``"Artist, Artist - Title (Mix)"``."""
    title = track.title
    if track.mix and track.mix.casefold() not in title.casefold():
        title = f"{title} ({track.mix})"
    return f"{', '.join(track.artists)} - {title}" if track.artists else title


def _release_title(data: dict[str, Any]) -> str:
    """``"Artist, Artist - Release name"``, or just the name."""
    raw_name = data.get("name")
    name = sanitize(raw_name if isinstance(raw_name, str) else "")
    artists: list[str] = []
    for artist in data.get("artists") or []:
        if isinstance(artist, dict) and isinstance(artist.get("name"), str):
            text = sanitize(artist["name"])
            if text:
                artists.append(text)
    if name and artists:
        return f"{', '.join(artists)} - {name}"
    return name


def _with_isrc(tracks: Sequence[Track], isrc: str) -> list[Track]:
    """The tracks carrying ``isrc``, each id once."""
    seen: set[str] = set()
    out: list[Track] = []
    for track in tracks:
        if track.isrc == isrc and track.key not in seen:
            seen.add(track.key)
            out.append(track)
    return out


def select_genres(
    genres: Sequence[GenreInfo], wanted: Sequence[str], *, log: logging.Logger | None = None
) -> list[GenreInfo]:
    """All genres by name, or only ``wanted`` (ids, slugs or names) in the configured order."""
    if not wanted:
        return sorted(genres, key=lambda g: (normalize_query(g.name), g.id))
    lookup: dict[str, GenreInfo] = {}
    for genre in genres:
        for token in (genre.id, (genre.slug or "").lower(), normalize_query(genre.name)):
            if token:
                lookup.setdefault(token, genre)
    selected: list[GenreInfo] = []
    for entry in wanted:
        match = lookup.get(entry.strip().lower()) or lookup.get(normalize_query(entry))
        if match is None:
            if log is not None:
                log.warning("Beatport has no genre %r (providers.beatport.genres)", entry)
            continue
        if match not in selected:
            selected.append(match)
    return selected
