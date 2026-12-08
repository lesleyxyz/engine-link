"""Shared fakes for the Spotify tests (this module holds no tests).

spotipy talks through ``requests``, which respx cannot intercept, so ``FakeSpotify`` is a
``requests`` transport adapter answering for accounts.spotify.com (the PKCE token
endpoint) and api.spotify.com (the Web API endpoints the provider uses), with the
February 2026 shapes: playlist entries carry ``item``, ``/playlists/{id}/items`` answers
403 for playlists the user neither owns nor collaborates on, and ``/search`` refuses a
``limit`` above 10. Everything is synthetic; ids are made-up 22-character ids.
"""

from __future__ import annotations

import base64
import hashlib
import json
import threading
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit

import requests
from requests.adapters import BaseAdapter
from requests.structures import CaseInsensitiveDict

CLIENT_ID = "0123456789abcdef0123456789abcdef"
SCOPE = "playlist-read-collaborative playlist-read-private user-library-read"
API = "https://api.spotify.com/v1/"


def tid(n: int) -> str:
    return f"{n:022d}"


def turi(n: int) -> str:
    return f"spotify:track:{tid(n)}"


def pid(n: int) -> str:
    return f"pl{n:020d}"


def image_id(n: int) -> str:
    return f"ab67616d00001e02{n:024d}"


def api_track(
    n: int,
    name: str = "",
    *,
    artists: tuple[str, ...] = ("Artist",),
    album: str = "Album",
    isrc: str | None = "",
    duration_ms: int = 200_000,
    release_date: str = "2020-05-01",
    precision: str = "day",
    explicit: bool = False,
    **extra: Any,
) -> dict[str, Any]:
    """A Web API track object (search, GET /tracks/{id}, saved tracks, playlist items)."""
    track_id = tid(n)
    obj: dict[str, Any] = {
        "type": "track",
        "id": track_id,
        "uri": f"spotify:track:{track_id}",
        "name": name or f"Track {n}",
        "href": f"{API}tracks/{track_id}",
        "external_urls": {"spotify": f"https://open.spotify.com/track/{track_id}"},
        "artists": [
            {"type": "artist", "id": f"ar{i:020d}", "name": a} for i, a in enumerate(artists)
        ],
        "album": {
            "type": "album",
            "album_type": "single",
            "id": f"al{n:020d}",
            "name": album,
            "release_date": release_date,
            "release_date_precision": precision,
            "images": [
                {
                    "url": f"https://i.scdn.co/image/ab67616d0000b273{n:024d}",
                    "width": 640,
                    "height": 640,
                },
                {"url": f"https://i.scdn.co/image/{image_id(n)}", "width": 300, "height": 300},
                {
                    "url": f"https://i.scdn.co/image/ab67616d00004851{n:024d}",
                    "width": 64,
                    "height": 64,
                },
            ],
            "artists": [{"type": "artist", "name": artists[0] if artists else ""}],
        },
        "duration_ms": duration_ms,
        "explicit": explicit,
        "is_local": False,
        "disc_number": 1,
        "track_number": 1,
        "external_ids": {"isrc": isrc if isrc != "" else f"GBAAA26{n:05d}"}
        if isrc is not None
        else {},
    }
    obj.update(extra)
    return obj


def features_obj(n: int, tempo: float, key: int, mode: int) -> dict[str, Any]:
    """An AudioFeaturesObject (Spotify's shape; ReccoBeats uses the same field names)."""
    track_id = tid(n)
    return {
        "type": "audio_features",
        "id": track_id,
        "uri": f"spotify:track:{track_id}",
        "tempo": tempo,
        "key": key,
        "mode": mode,
        "danceability": 0.5,
        "energy": 0.8,
    }


def playlist_obj(
    n: int, name: str, *, snapshot: str = "snap-1", total: int = 0, owner: str = "me"
) -> dict[str, Any]:
    """A SimplifiedPlaylistObject as GET /me/playlists lists it."""
    playlist_id = pid(n)
    return {
        "type": "playlist",
        "id": playlist_id,
        "uri": f"spotify:playlist:{playlist_id}",
        "name": name,
        "snapshot_id": snapshot,
        "collaborative": False,
        "public": False,
        "owner": {"type": "user", "id": owner, "display_name": owner},
        "items": {"href": f"{API}playlists/{playlist_id}/items", "total": total},
        "images": [],
    }


def response(
    request: requests.PreparedRequest,
    status: int,
    body: Any = None,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp.reason = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
                   404: "Not Found", 429: "Too Many Requests"}.get(status, "Error")  # fmt: skip
    resp._content = b"" if body is None else json.dumps(body).encode("utf-8")
    resp.headers = CaseInsensitiveDict({"Content-Type": "application/json", **(headers or {})})
    resp.url = request.url or ""
    resp.request = request
    resp.encoding = "utf-8"
    return resp


def api_error(status: int, message: str) -> dict[str, Any]:
    return {"error": {"status": status, "message": message}}


Failure = tuple[int, Any, dict[str, str]]


class FakeSpotify(BaseAdapter):
    """accounts.spotify.com and api.spotify.com, in memory (thread-safe enough: spotipy
    calls arrive from the hub's worker threads)."""

    def __init__(self) -> None:
        super().__init__()
        self.lock = threading.Lock()
        self.requests: list[requests.PreparedRequest] = []
        self.token_requests: list[dict[str, str]] = []
        self.access_token = "access-0"
        self.refresh_token = "refresh-0"
        self.issued = 0
        self.rotate_refresh = True
        self.granted_scope = SCOPE
        self.code = "the-auth-code"
        self.code_challenge: str | None = None  # checked against code_verifier when set
        self.token_failures: list[Failure] = []
        self.failures: dict[str, list[Failure]] = {}  # path prefix -> answers to give first
        self.delays: dict[str, float] = {}  # path prefix -> seconds to sleep
        self.me: dict[str, Any] = {"id": "me", "display_name": "Test User"}
        self.saved: list[dict[str, Any]] = []  # SavedTrackObjects
        self.playlists: list[dict[str, Any]] = []
        self.items: dict[str, list[dict[str, Any]]] = {}  # playlist id -> entries
        self.forbidden: set[str] = set()  # playlists /items refuses with 403
        self.search_results: list[dict[str, Any]] = []
        self.tracks: dict[str, dict[str, Any]] = {}
        # GET /audio-features: 403 as for every app created after 2024-11-27, else 200 with
        # these objects by track id (null for the others).
        self.audio_features_status = 403
        self.audio_features: dict[str, dict[str, Any]] = {}

    # -- test helpers -------------------------------------------------------------------------

    def session(self) -> requests.Session:
        session = requests.Session()
        session.mount("https://", self)
        session.mount("http://", self)
        return session

    def token_json(self, *, expires_at: float, scope: str = SCOPE) -> str:
        return json.dumps(
            {
                "access_token": self.access_token,
                "refresh_token": self.refresh_token,
                "token_type": "Bearer",
                "expires_in": 3600,
                "expires_at": int(expires_at),
                "scope": scope,
                "client_id": CLIENT_ID,
            }
        )

    def save(self, track: dict[str, Any], added_at: str = "2026-01-02T03:04:05Z") -> None:
        self.saved.append({"added_at": added_at, "track": track})

    def add_playlist(
        self,
        n: int,
        name: str,
        tracks: list[dict[str, Any]],
        *,
        snapshot: str = "snap-1",
        owner: str = "me",
        forbidden: bool = False,
    ) -> str:
        obj = playlist_obj(n, name, snapshot=snapshot, total=len(tracks), owner=owner)
        self.playlists.append(obj)
        self.items[obj["id"]] = [
            {"added_at": "2026-02-03T04:05:06Z", "is_local": False, "added_by": None, "item": t}
            for t in tracks
        ]
        if forbidden:
            self.forbidden.add(obj["id"])
        return str(obj["id"])

    def calls(self, prefix: str, method: str = "GET") -> list[requests.PreparedRequest]:
        out = []
        for r in self.requests:
            parts = urlsplit(r.url or "")
            if r.method == method and f"{parts.hostname}{parts.path}".startswith(prefix):
                out.append(r)
        return out

    def params(self, request: requests.PreparedRequest) -> dict[str, str]:
        return dict(parse_qsl(urlsplit(request.url or "").query))

    # -- adapter ------------------------------------------------------------------------------

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        with self.lock:
            self.requests.append(request)
        parts = urlsplit(request.url or "")
        for prefix, seconds in self.delays.items():
            if parts.path.startswith(prefix):
                time.sleep(seconds)
        if parts.hostname == "accounts.spotify.com" and parts.path == "/api/token":
            return self._token(request)
        if parts.hostname != "api.spotify.com":
            raise requests.ConnectionError(f"no route to {parts.hostname}")
        with self.lock:
            for prefix, queue in self.failures.items():
                if parts.path.startswith(prefix) and queue:
                    status, body, headers = queue.pop(0)
                    return response(request, status, body, headers)
        if request.headers.get("Authorization") != f"Bearer {self.access_token}":
            return response(request, 401, api_error(401, "The access token expired"))
        return self._api(request, parts.path, dict(parse_qsl(parts.query)))

    def close(self) -> None:
        pass

    def _token(self, request: requests.PreparedRequest) -> requests.Response:
        body = request.body.decode() if isinstance(request.body, bytes) else str(request.body or "")
        form = {k: v[0] for k, v in parse_qs(body).items()}
        with self.lock:
            self.token_requests.append(form)
            if self.token_failures:
                status, failure, headers = self.token_failures.pop(0)
                return response(request, status, failure, headers)
            grant = form.get("grant_type")
            if form.get("client_id") != CLIENT_ID:
                return response(
                    request, 400, {"error": "invalid_client", "error_description": "Invalid client"}
                )
            if grant == "authorization_code":
                if form.get("code") != self.code:
                    return response(
                        request,
                        400,
                        {
                            "error": "invalid_grant",
                            "error_description": "Invalid authorization code",
                        },
                    )
                if self.code_challenge is not None:
                    digest = hashlib.sha256(form.get("code_verifier", "").encode()).digest()
                    if base64.urlsafe_b64encode(digest).decode().rstrip("=") != self.code_challenge:
                        return response(
                            request,
                            400,
                            {
                                "error": "invalid_grant",
                                "error_description": "code_verifier was incorrect",
                            },
                        )
            elif grant == "refresh_token":
                if form.get("refresh_token") != self.refresh_token:
                    return response(
                        request,
                        400,
                        {"error": "invalid_grant", "error_description": "Refresh token revoked"},
                    )
            else:
                return response(request, 400, {"error": "unsupported_grant_type"})
            self.issued += 1
            self.access_token = f"access-{self.issued}"
            answer: dict[str, Any] = {
                "access_token": self.access_token,
                "token_type": "Bearer",
                "expires_in": 3600,
                "scope": self.granted_scope,
            }
            if grant == "authorization_code" or self.rotate_refresh:
                self.refresh_token = f"refresh-{self.issued}"
                answer["refresh_token"] = self.refresh_token
        return response(request, 200, answer)

    def _page(
        self,
        request: requests.PreparedRequest,
        items: list[Any],
        query: dict[str, str],
        cap: int = 50,
    ) -> dict[str, Any] | requests.Response:
        limit = int(query.get("limit", "20"))
        offset = int(query.get("offset", "0"))
        if not 0 < limit <= cap:
            return response(request, 400, api_error(400, "Invalid limit"))
        chunk = items[offset : offset + limit]
        nxt = None
        if offset + limit < len(items):
            base = (request.url or "").split("?", 1)[0]
            nxt = f"{base}?{urlencode({**query, 'offset': offset + limit, 'limit': limit})}"
        return {"href": request.url, "items": chunk, "limit": limit, "offset": offset,
                "total": len(items), "next": nxt, "previous": None}  # fmt: skip

    def _api(
        self, request: requests.PreparedRequest, path: str, query: dict[str, str]
    ) -> requests.Response:
        route = path.removeprefix("/v1/").rstrip("/")
        body: Any
        if route == "me":
            body = self.me
        elif route == "me/tracks":
            body = self._page(request, self.saved, query)
        elif route == "me/playlists":
            body = self._page(request, self.playlists, query)
        elif route.startswith("playlists/") and route.endswith("/items"):
            playlist_id = route.split("/")[1]
            if playlist_id in self.forbidden:
                return response(request, 403, api_error(403, "Forbidden"))
            if playlist_id not in self.items:
                return response(request, 404, api_error(404, "Resource not found"))
            body = self._page(request, self.items[playlist_id], query)
        elif route == "search":
            if query.get("type") != "track":
                return response(request, 400, api_error(400, "Unsupported type"))
            q = query.get("q", "").casefold()
            hits = [
                t for t in self.search_results if any(w in t["name"].casefold() for w in q.split())
            ]
            page = self._page(request, hits, query, cap=10)
            body = page if isinstance(page, requests.Response) else {"tracks": page}
        elif route == "audio-features":
            ids = [i for i in query.get("ids", "").split(",") if i]
            if not 0 < len(ids) <= 100:
                return response(request, 400, api_error(400, "Invalid ids"))
            if self.audio_features_status != 200:
                status = self.audio_features_status
                return response(request, status, api_error(status, "Forbidden"))
            body = {"audio_features": [self.audio_features.get(i) for i in ids]}
        elif route.startswith("tracks/"):
            found = self.tracks.get(route.split("/", 1)[1])
            if found is None:
                return response(request, 404, api_error(404, "Resource not found"))
            body = found
        else:
            return response(request, 404, api_error(404, "Service not found"))
        if isinstance(body, requests.Response):
            return body
        return response(request, 200, body)


def fail(
    fake: FakeSpotify,
    prefix: str,
    status: int,
    *,
    times: int = 1,
    headers: dict[str, str] | None = None,
) -> None:
    """Make the next ``times`` calls under ``prefix`` answer ``status``."""
    fake.failures.setdefault(prefix, []).extend(
        [(status, api_error(status, f"fake {status}"), headers or {})] * times
    )


def challenge_of(url: str) -> dict[str, str]:
    """The query of an authorize URL."""
    return dict(parse_qsl(urlsplit(url).query))


SessionFactory = Callable[[], requests.Session]
