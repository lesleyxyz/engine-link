"""Beatport API v4 catalog client over the hub's rate-limited HTTP client.

What was verified against api.beatport.com on 2026-10-24 (no account available):

- Routes. Without credentials an existing route answers 401 and an unknown one 404 (with
  404 controls on the same patterns), which confirms ``catalog/search/``,
  ``catalog/tracks/<id>/``, ``catalog/tracks/top/100/``, ``catalog/genres/``,
  ``catalog/genres/<id>/top/100/``, ``catalog/charts/``, ``catalog/charts/<id>/tracks/``
  and ``my/account/``. ``catalog/search`` without the slash answers 301.
- Search parameters, from the docs page bundle: ``q``, ``type`` (required when filtering),
  ``page`` and ``per_page`` (default 25). Track filters include ``artist_name``, ``bpm``,
  ``genre_id``, ``genre_name``, ``key_name``, ``label_name`` and ``release_name``.
- ``catalog/tracks/`` exists (401, checked 2026-10-25). It takes the catalog's track
  filters, ``isrc`` among them: documented, but not verified with an account, so
  ``tracks_by_isrc`` callers check every result's ISRC.

Checked with an account on 2026-10-26: ``my/playlists/`` (the user's playlists, paginated
``{"results", "next", "count", "page": "1/3"}``, each with ``id``, ``name``,
``track_count``, ``updated_date``, ``is_public``), ``my/playlists/<id>/`` and
``my/playlists/<id>/tracks/`` (items ``{"id", "position", "track": {...}, "tombstoned"}``),
the same two under ``catalog/playlists/<id>/`` for public playlists, ``catalog/charts/<id>/``
(the chart with ``name`` and ``person.owner_name``), ``catalog/releases/<id>/`` and
``catalog/releases/<id>/tracks/`` (full track objects, ISRC included).

Inferred, not verified (the OpenAPI document needs an account too): the response shapes
(search results under ``"tracks"`` as beets-beatport4 reads them; lists paginated as
``{"results", "next", "count"}``), the filter value formats, and the chart list's
``order_by``/``is_approved`` parameters. The client validates shapes defensively
(``ProviderUnavailable`` on anything else) and retries a filtered request without its
extra parameters when Beatport answers 400.

Every catalog request carries the bearer token. A 401 triggers one forced refresh and a
retry, then ``AuthExpired``. The token is never sent to any other host: pagination links
are only followed on api.beatport.com, and images (public CDN URLs) are fetched without it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx

from hub.providers.base import (
    AuthExpired,
    NotFound,
    ProviderHttp,
    ProviderUnavailable,
    RateLimited,
)
from hub.providers.beatport.auth import API_BASE, BeatportAuth

logger = logging.getLogger(__name__)

TOP_LIST_SIZE = 100
LIST_PAGE_SIZE = 100
MAX_LIST_PAGES = 4  # a Top 100 is at most 4 pages even at Beatport's default page size
MAX_GENRES = 500
MAX_CHART_TRACKS = 200
MAX_IMAGE_BYTES = 8 * 1024 * 1024
ISRC_PAGE_SIZE = 25  # releases of one recording
MAX_PLAYLISTS = 500  # the user's own playlists listed under "My Playlists"
MAX_PLAYLIST_TRACKS = 2000
MAX_RELEASE_TRACKS = 200


class BadRequest(ProviderUnavailable):
    """Beatport answered 400: usually a parameter it does not accept."""


@dataclass(frozen=True)
class Page:
    """One page of a list endpoint."""

    items: list[dict[str, Any]] = field(default_factory=list)
    total: int | None = None
    next_url: str | None = None


def _retry_after(resp: httpx.Response) -> float | None:
    try:
        value = float(resp.headers.get("Retry-After", ""))
    except ValueError:
        return None
    return value if value >= 0 else None


def parse_page(payload: Any, *, key: str | None = None, what: str = "list") -> Page:
    """Validate a list response: a bare list, ``{"results": [...]}``, or (for search)
    ``{key: [...]}`` / ``{key: {"results": [...]}}``. Anything else is ProviderUnavailable."""
    total: int | None = None
    next_url: str | None = None
    items: Any
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        if key is not None and key in payload:
            inner = payload[key]
            if isinstance(inner, dict):
                return parse_page(inner, what=what)
            items = inner
        elif "results" in payload:
            items = payload["results"]
        elif not payload:
            items = []
        else:
            raise ProviderUnavailable(f"unexpected Beatport {what} response")
        count = payload.get("count")
        if isinstance(count, int) and not isinstance(count, bool) and count >= 0:
            total = count
        link = payload.get("next")
        if isinstance(link, str) and link:
            next_url = link
    else:
        raise ProviderUnavailable(f"unexpected Beatport {what} response")
    if not isinstance(items, list):
        raise ProviderUnavailable(f"unexpected Beatport {what} response")
    objects = [item for item in items if isinstance(item, dict)]
    if items and not objects:
        raise ProviderUnavailable(f"unexpected Beatport {what} items")
    return Page(items=objects, total=total, next_url=next_url)


class BeatportApi:
    def __init__(
        self,
        http: ProviderHttp,
        auth: BeatportAuth,
        *,
        timeout_s: float = 8.0,
        log: logging.Logger | None = None,
        base_url: str = API_BASE,
    ) -> None:
        self._http = http
        self._auth = auth
        self._timeout = timeout_s
        self._log = log or logger
        self._base = base_url.rstrip("/")
        parts = urlsplit(self._base)
        self._origin = (parts.scheme, parts.netloc)

    # -- endpoints -----------------------------------------------------------------------

    async def account(self) -> dict[str, Any]:
        """``GET /my/account/``: proves a token works."""
        data = await self._get_json("my/account/")
        if not isinstance(data, dict):
            raise ProviderUnavailable("unexpected Beatport account response")
        return data

    async def search_tracks(
        self, q: str, per_page: int, filters: Mapping[str, str] | None = None
    ) -> Page:
        """``GET /catalog/search/?q=..&type=tracks&per_page=..`` plus Beatport track filters.

        When Beatport rejects the filters (400) the search runs again without them; the
        core applies Engine's filters to the results anyway.
        """
        params: dict[str, Any] = {"q": q, "type": "tracks", "per_page": per_page}
        if filters:
            try:
                payload = await self._get_json("catalog/search/", {**params, **filters})
            except BadRequest:
                self._log.info(
                    "Beatport rejected the search filters %s; searching without them",
                    ", ".join(sorted(filters)),
                )
            else:
                return parse_page(payload, key="tracks", what="search")
        return parse_page(
            await self._get_json("catalog/search/", params), key="tracks", what="search"
        )

    async def tracks_by_isrc(
        self, isrc: str, per_page: int = ISRC_PAGE_SIZE
    ) -> list[dict[str, Any]]:
        """``GET /catalog/tracks/?isrc=..``: the catalog's tracks filtered by ISRC (one
        recording can be on several releases). ``isrc`` is a documented track filter of the
        v4 catalog, not verified against the live API: callers must check each track's
        ``isrc`` themselves, in case Beatport ignores the filter. A 400 (the filter refused)
        gives an empty list."""
        try:
            payload = await self._get_json("catalog/tracks/", {"isrc": isrc, "per_page": per_page})
        except BadRequest:
            self._log.info("Beatport rejected the ISRC filter of the track list")
            return []
        return parse_page(payload, what="ISRC lookup").items

    async def track(self, track_id: str) -> dict[str, Any] | None:
        """``GET /catalog/tracks/<id>/``; None when Beatport has no such track."""
        data = await self._get_json(f"catalog/tracks/{track_id}/", not_found_ok=True)
        if data is None:
            return None
        if not isinstance(data, dict) or not ({"id", "track_id"} & data.keys()):
            raise ProviderUnavailable("unexpected Beatport track response")
        return data

    async def genres(self) -> list[dict[str, Any]]:
        """``GET /catalog/genres/``, every page."""
        return await self._collect(
            "catalog/genres/",
            {"per_page": LIST_PAGE_SIZE},
            limit=MAX_GENRES,
            max_pages=MAX_GENRES // LIST_PAGE_SIZE,
            what="genre list",
        )

    async def genre_top100(self, genre_id: str) -> list[dict[str, Any]]:
        """``GET /catalog/genres/<id>/top/100/``."""
        return await self._collect(
            f"catalog/genres/{genre_id}/top/{TOP_LIST_SIZE}/",
            {"per_page": LIST_PAGE_SIZE},
            limit=TOP_LIST_SIZE,
            max_pages=MAX_LIST_PAGES,
            what="genre Top 100",
        )

    async def top100(self) -> list[dict[str, Any]]:
        """``GET /catalog/tracks/top/100/``: the overall Top 100."""
        return await self._collect(
            f"catalog/tracks/top/{TOP_LIST_SIZE}/",
            {"per_page": LIST_PAGE_SIZE},
            limit=TOP_LIST_SIZE,
            max_pages=MAX_LIST_PAGES,
            what="Top 100",
        )

    async def charts(self, per_page: int) -> list[dict[str, Any]]:
        """``GET /catalog/charts/``: the newest approved charts.

        ``order_by``/``is_approved`` are inferred parameter names; on a 400 the plain list
        is used.
        """
        params: dict[str, Any] = {"per_page": per_page}
        try:
            return await self._collect(
                "catalog/charts/",
                {**params, "order_by": "-publish_date", "is_approved": "true"},
                limit=per_page,
                max_pages=1,
                what="chart list",
            )
        except BadRequest:
            self._log.info("Beatport rejected the chart list ordering; using its default order")
        return await self._collect(
            "catalog/charts/", params, limit=per_page, max_pages=1, what="chart list"
        )

    async def chart_tracks(self, chart_id: str) -> list[dict[str, Any]]:
        """``GET /catalog/charts/<id>/tracks/``."""
        return await self._collect(
            f"catalog/charts/{chart_id}/tracks/",
            {"per_page": LIST_PAGE_SIZE},
            limit=MAX_CHART_TRACKS,
            max_pages=MAX_LIST_PAGES,
            what="chart tracks",
        )

    async def chart(self, chart_id: str) -> dict[str, Any] | None:
        """``GET /catalog/charts/<id>/``; None when Beatport has no such chart."""
        return await self._object(f"catalog/charts/{chart_id}/", "chart")

    async def release(self, release_id: str) -> dict[str, Any] | None:
        """``GET /catalog/releases/<id>/``; None when Beatport has no such release."""
        return await self._object(f"catalog/releases/{release_id}/", "release")

    async def release_tracks(self, release_id: str) -> list[dict[str, Any]]:
        """``GET /catalog/releases/<id>/tracks/``, in the release's order."""
        return await self._collect(
            f"catalog/releases/{release_id}/tracks/",
            {"per_page": LIST_PAGE_SIZE},
            limit=MAX_RELEASE_TRACKS,
            max_pages=MAX_RELEASE_TRACKS // LIST_PAGE_SIZE,
            what="release tracks",
        )

    async def my_playlists(self) -> list[dict[str, Any]]:
        """``GET /my/playlists/``: the logged-in user's own playlists, every page."""
        return await self._collect(
            "my/playlists/",
            {"per_page": LIST_PAGE_SIZE},
            limit=MAX_PLAYLISTS,
            max_pages=MAX_PLAYLISTS // LIST_PAGE_SIZE,
            what="playlist list",
        )

    async def playlist(self, playlist_id: str) -> tuple[dict[str, Any], bool] | None:
        """A playlist and whether it is the user's own: ``GET /my/playlists/<id>/``, else
        the public ``GET /catalog/playlists/<id>/``; None when neither has it."""
        own = await self._object(f"my/playlists/{playlist_id}/", "playlist", refused_ok=True)
        if own is not None:
            return own, True
        shared = await self._object(f"catalog/playlists/{playlist_id}/", "playlist")
        return None if shared is None else (shared, False)

    async def playlist_tracks(self, playlist_id: str, *, own: bool) -> list[dict[str, Any]]:
        """The tracks of a playlist in its order (``my/`` for the user's own, ``catalog/``
        for a public one); entries Beatport has taken down (``tombstoned``) are left out."""
        base = "my/playlists" if own else "catalog/playlists"
        items = await self._collect(
            f"{base}/{playlist_id}/tracks/",
            {"per_page": LIST_PAGE_SIZE},
            limit=MAX_PLAYLIST_TRACKS,
            max_pages=MAX_PLAYLIST_TRACKS // LIST_PAGE_SIZE,
            what="playlist tracks",
        )
        tracks: list[dict[str, Any]] = []
        for item in items:
            track = item.get("track")
            if isinstance(track, dict) and item.get("tombstoned") is not True:
                tracks.append(track)
        return tracks

    async def _object(
        self, path: str, what: str, *, refused_ok: bool = False
    ) -> dict[str, Any] | None:
        """One object, or None on 404 (and on 403 with ``refused_ok``)."""
        try:
            data = await self._get_json(path, not_found_ok=True)
        except AuthExpired:
            if not refused_ok:
                raise
            # 403: not this user's (or it is private); a 401 never gets here twice.
            return None
        if data is None:
            return None
        if not isinstance(data, dict) or "id" not in data:
            raise ProviderUnavailable(f"unexpected Beatport {what} response")
        return data

    async def image(self, url: str) -> bytes | None:
        """A cover image, or None. Fetched without the bearer token: Beatport images are
        public CDN URLs on another host."""
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            return None
        resp = await self._http.get(url, headers={"Accept": "image/*"}, timeout=self._timeout)
        if resp.status_code != 200 or not resp.content or len(resp.content) > MAX_IMAGE_BYTES:
            return None
        return resp.content

    # -- plumbing ------------------------------------------------------------------------

    def _url(self, path_or_url: str) -> str:
        if "://" not in path_or_url:
            return f"{self._base}/{path_or_url.lstrip('/')}"
        parts = urlsplit(path_or_url)
        if (parts.scheme, parts.netloc) != self._origin:
            # Never hand the bearer token to another host.
            raise ProviderUnavailable("refusing a Beatport link to another host")
        return path_or_url

    async def _authorized_get(
        self, url: str, params: Mapping[str, Any] | None, token: str
    ) -> httpx.Response | None:
        """The response, or None when the HTTP layer turned a 401 into AuthExpired."""
        try:
            return await self._http.get(
                url,
                params=params,
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                timeout=self._timeout,
            )
        except AuthExpired:
            return None

    async def _get_json(
        self,
        path_or_url: str,
        params: Mapping[str, Any] | None = None,
        *,
        not_found_ok: bool = False,
    ) -> Any:
        url = self._url(path_or_url)
        token = await self._auth.access_token()
        resp = await self._authorized_get(url, params, token)
        if resp is None or resp.status_code == 401:
            # The token was rejected: one forced refresh and a retry, then give up.
            token = await self._auth.access_token(force_refresh=True, rejected=token)
            resp = await self._authorized_get(url, params, token)
            if resp is None or resp.status_code == 401:
                raise AuthExpired("Beatport rejected the access token even after a refresh")
        return self._decode(resp, url, not_found_ok=not_found_ok)

    def _decode(self, resp: httpx.Response, url: str, *, not_found_ok: bool) -> Any:
        status = resp.status_code
        path = urlsplit(url).path
        if 200 <= status < 300:
            try:
                return resp.json()
            except ValueError:
                raise ProviderUnavailable(f"Beatport sent invalid JSON for {path}") from None
        if status == 404:
            if not_found_ok:
                return None
            raise NotFound(f"Beatport has nothing at {path}")
        if status == 429:
            raise RateLimited(_retry_after(resp), f"Beatport rate limit on {path}")
        if status == 403:
            raise AuthExpired(f"Beatport refused access to {path} (HTTP 403)")
        if status == 400:
            raise BadRequest(f"Beatport rejected the request for {path} (HTTP 400)")
        raise ProviderUnavailable(f"Beatport answered HTTP {status} for {path}")

    async def _collect(
        self,
        path: str,
        params: Mapping[str, Any],
        *,
        limit: int,
        max_pages: int,
        what: str,
    ) -> list[dict[str, Any]]:
        """A list endpoint's items, following ``next`` links on Beatport's own host."""
        page = parse_page(await self._get_json(path, params), what=what)
        items = list(page.items)
        next_url, pages = page.next_url, 1
        while next_url and len(items) < limit and pages < max(1, max_pages):
            next_url = urljoin(f"{self._base}/", next_url)
            parts = urlsplit(next_url)
            if (parts.scheme, parts.netloc) != self._origin:
                self._log.debug("not following a Beatport next link to %s", parts.netloc)
                break
            page = parse_page(await self._get_json(next_url), what=what)
            items.extend(page.items)
            next_url, pages = page.next_url, pages + 1
        return items[:limit]
