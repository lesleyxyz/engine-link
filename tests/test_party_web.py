"""The party's HTTP servers (hub/party/web.py) and QR codes (hub/party/qr.py).

Real HTTP on 127.0.0.1 (aiohttp's TestServer) in front of a fake ``PartyApi``, with the
pages read from a temporary static directory. A test-only middleware in front of the
server's own lets a request pose as coming from another peer (``X-Test-Peer``), the way
cloudflared on this computer or a phone on the LAN would look.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestClient, TestServer
from aiohttp.typedefs import Handler
from yarl import URL

from hub.config import PartyConfig
from hub.party.models import (
    DJ_COOKIE,
    GUEST_COOKIE,
    DjGuest,
    DjGuestAction,
    DjRequest,
    DjRequestAction,
    DjSession,
    DjSessionAction,
    DjState,
    DjStats,
    GuestMe,
    GuestRequest,
    GuestState,
    PartyError,
    QueueAnswer,
    RequestAnswer,
    SearchAnswer,
    TunnelStatus,
)
from hub.party.qr import qr_svg, qr_terminal
from hub.party.web import CSP, DjServer, GuestServer, RateLimiter, rate_key

LOG = logging.getLogger("tests.party_web")
DJ_TOKEN = "dj-token-0123456789abcdefghijklmnopq"
GUEST_TOKEN = "guest-token-0123456789abcdefghij"
WRITE = {"X-Party": "1"}
LINK = "https://quiet-river-dance.trycloudflare.com/?k=ABCD1234"

Client = TestClient[web.Request, web.Application]


# --------------------------------------------------------------------------------------
# A fake PartyApi
# --------------------------------------------------------------------------------------


class FakeApi:
    """Records the calls; ``fail`` makes every guest and DJ call raise it."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.fail: BaseException | None = None
        self.link: str | None = None
        self.csv = "time,status,artist,title\n21:04,played,Zoë,Shine On\n"

    def _call(self, name: str, *args: Any) -> None:
        self.calls.append((name, args))
        if self.fail is not None:
            raise self.fail

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]

    @staticmethod
    def _state(token: str | None) -> GuestState:
        me = None if token is None else GuestMe(name="Anna", open_requests=0, max_open=3)
        return GuestState(
            title="Party",
            session_id=1,
            code_required=True,
            allow_messages=True,
            max_message_chars=80,
            me=me,
        )

    @staticmethod
    def _request(request_id: int) -> GuestRequest:
        return GuestRequest(
            id=request_id,
            ref="beatport:1",
            title="Shine On",
            artist="Artist",
            source="Beatport",
            status="queued",
            created_at=1.0,
        )

    # -- guest -------------------------------------------------------------------------

    async def state(self, token: str | None) -> GuestState:
        self._call("state", token)
        return self._state(token)

    async def join(self, name: str, code: str | None) -> tuple[str, GuestState]:
        self._call("join", name, code)
        return GUEST_TOKEN, self._state(GUEST_TOKEN)

    async def rename(self, token: str | None, name: str) -> GuestState:
        self._call("rename", token, name)
        return self._state(token)

    async def search(self, token: str | None, text: str) -> SearchAnswer:
        self._call("search", token, text)
        return SearchAnswer(query=text, tracks=[])

    async def request(self, token: str | None, ref: str, message: str | None) -> RequestAnswer:
        self._call("request", token, ref, message)
        return RequestAnswer(request=self._request(7), state=self._state(token))

    async def vote(self, token: str | None, request_id: int, on: bool) -> GuestRequest:
        self._call("vote", token, request_id, on)
        return self._request(request_id)

    async def withdraw(self, token: str | None, request_id: int) -> None:
        self._call("withdraw", token, request_id)

    async def queue(self, token: str | None) -> QueueAnswer:
        self._call("queue", token)
        return QueueAnswer(state=self._state(token), queue=[], played=[], mine=[])

    # -- DJ ----------------------------------------------------------------------------

    async def dj_token(self) -> str:
        return DJ_TOKEN

    async def dj_state(self, reference: str | None = None) -> DjState:
        self._call("dj_state", reference)
        return self._dj_state()

    @staticmethod
    def _dj_state() -> DjState:
        return DjState(
            session=DjSession(id=1, title="Party", code="ABCD1234", started_at=1.0),
            local_guest_url="http://127.0.0.1:8770/?k=ABCD1234",
            tunnel=TunnelStatus(mode="off", state="off"),
            stats=DjStats(guests=0, requests=0, queued=0, played=0, declined=0, votes=0),
        )

    async def dj_request(
        self, request_id: int, action: DjRequestAction, note: str | None = None
    ) -> DjRequest:
        self._call("dj_request", request_id, action, note)
        return DjRequest(
            id=request_id,
            ref="beatport:1",
            title="Shine On",
            artist="Artist",
            source="Beatport",
            status="declined",
            availability="ready",
            votes=1,
            created_at=1.0,
        )

    async def dj_guest(self, guest_id: str, action: DjGuestAction) -> DjGuest:
        self._call("dj_guest", guest_id, action)
        return DjGuest(
            id=guest_id,
            name="Anna",
            requests=1,
            votes=0,
            blocked=True,
            created_at=1.0,
            last_seen_at=2.0,
        )

    async def dj_session(self, action: DjSessionAction, text: str | None = None) -> DjState:
        self._call("dj_session", action, text)
        return self._dj_state()

    async def dj_export_csv(self) -> str:
        self._call("dj_export_csv")
        return self.csv

    async def guest_link(self) -> str | None:
        return self.link

    # -- wiring ------------------------------------------------------------------------

    def set_tunnel(self, status: TunnelStatus) -> None:
        pass

    def set_local_urls(self, local: str, lan: str | None) -> None:
        pass


# --------------------------------------------------------------------------------------
# Servers under test
# --------------------------------------------------------------------------------------


@web.middleware
async def fake_peer(request: web.Request, handler: Handler) -> web.StreamResponse:
    peer = request.headers.get("X-Test-Peer")
    return await handler(request.clone(remote=peer) if peer else request)


@pytest.fixture
def static_dir(tmp_path: Path) -> Path:
    root = tmp_path / "static"
    guest, dj = root / "guest", root / "dj"
    (guest / "sub").mkdir(parents=True)
    dj.mkdir()
    (guest / "index.html").write_text("<!DOCTYPE html><title>guest page</title>", "utf-8")
    (guest / "app.js").write_text("console.log('guest');", "utf-8")
    (guest / "app.css").write_text("body { color: red; }", "utf-8")
    (guest / "icon.svg").write_text("<svg xmlns='http://www.w3.org/2000/svg'/>", "utf-8")
    (guest / "notes.txt").write_text("not a page asset", "utf-8")
    (guest / "sub" / "x.js").write_text("nested", "utf-8")
    (root / "secret.js").write_text("SECRET", "utf-8")
    (dj / "index.html").write_text("<!DOCTYPE html><title>dj page</title>", "utf-8")
    (dj / "poster.html").write_text("<!DOCTYPE html><title>poster</title>", "utf-8")
    (dj / "dj.js").write_text("console.log('dj');", "utf-8")
    return root


@contextlib.asynccontextmanager
async def open_guest(static_dir: Path, api: FakeApi, **tunables: Any) -> AsyncIterator[Client]:
    cls = type("TunedGuestServer", (GuestServer,), tunables) if tunables else GuestServer
    server = cls(api, config=PartyConfig(), log=LOG, static_dir=static_dir)
    app = server.create_app()
    app.middlewares.insert(0, fake_peer)
    async with TestClient(TestServer(app)) as client:
        yield client


@contextlib.asynccontextmanager
async def open_dj(static_dir: Path, api: FakeApi) -> AsyncIterator[Client]:
    server = DjServer(api, config=PartyConfig(), log=LOG, static_dir=static_dir)
    app = server.create_app()
    app.middlewares.insert(0, fake_peer)
    async with TestClient(TestServer(app)) as client:
        yield client


def set_cookies(resp: Any) -> list[str]:
    return list(resp.headers.getall("Set-Cookie", []))


# --------------------------------------------------------------------------------------
# Guest server
# --------------------------------------------------------------------------------------


async def test_guest_page_assets_and_security_headers(static_dir: Path) -> None:
    async with open_guest(static_dir, FakeApi()) as client:
        resp = await client.get("/?k=ABCD1234")
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "text/html; charset=utf-8"
        assert "guest page" in await resp.text()
        assert resp.headers["Content-Security-Policy"] == CSP
        assert resp.headers["X-Content-Type-Options"] == "nosniff"
        assert resp.headers["Referrer-Policy"] == "no-referrer"
        assert resp.headers["X-Frame-Options"] == "DENY"
        assert resp.headers["Permissions-Policy"] == "camera=(), microphone=(), geolocation=()"
        assert resp.headers["Cache-Control"] == "no-store"
        assert "aiohttp" not in resp.headers.get("Server", "")

        resp = await client.get("/assets/app.js")
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "text/javascript; charset=utf-8"
        assert "max-age=" in resp.headers["Cache-Control"]
        assert (await client.get("/assets/app.css")).headers["Content-Type"].startswith("text/css")
        assert (
            (await client.get("/assets/icon.svg"))
            .headers["Content-Type"]
            .startswith("image/svg+xml")
        )

        resp = await client.get("/api/state")
        assert resp.status == 200
        assert resp.headers["Cache-Control"] == "no-store"
        assert resp.headers["Content-Security-Policy"] == CSP


async def test_guest_assets_refuse_traversal_and_other_files(static_dir: Path) -> None:
    refused = [
        "/assets/notes.txt",  # not a whitelisted extension
        "/assets/sub",  # a directory
        "/assets/sub%2Fx.js",
        "/assets/..%2Fsecret.js",
        "/assets/%2E%2E%2Fsecret.js",
        "/assets/..%5Csecret.js",
        "/assets/.%2E/secret.js",
        "/assets/APP.JS",  # another case of an existing file (Windows would open it)
        "/assets/app.js.",  # a trailing dot (Windows would open app.js)
        "/assets/missing.js",
        "/secret.js",
        "/static/guest/app.js",
    ]
    async with open_guest(static_dir, FakeApi()) as client:
        for path in refused:
            resp = await client.get(URL(path, encoded=True))
            body = await resp.text()
            assert resp.status == 404, path
            assert "SECRET" not in body and "nested" not in body, path
            assert resp.headers["Content-Security-Policy"] == CSP, path

        resp = await client.get("/api/nothing")
        assert resp.status == 404
        assert (await resp.json())["code"] == "not_found"


async def test_guest_assets_never_follow_symlinks(static_dir: Path) -> None:
    link = static_dir / "guest" / "link.js"
    try:
        os.symlink(static_dir / "secret.js", link)
    except (OSError, NotImplementedError):
        pytest.skip("this system does not let the test create symlinks")
    async with open_guest(static_dir, FakeApi()) as client:
        resp = await client.get("/assets/link.js")
        assert resp.status == 404
        assert "SECRET" not in await resp.text()


async def test_join_sets_the_guest_cookie_and_calls_carry_its_token(static_dir: Path) -> None:
    api = FakeApi()
    async with open_guest(static_dir, api) as client:
        resp = await client.post("/api/join", json={"name": "Anna", "code": "K1"}, headers=WRITE)
        assert resp.status == 200
        assert (await resp.json())["me"]["name"] == "Anna"
        (cookie,) = set_cookies(resp)
        assert cookie.startswith(f"{GUEST_COOKIE}={GUEST_TOKEN};")
        attrs = {part.strip().lower() for part in cookie.split(";")[1:]}
        assert {"httponly", "path=/", "samesite=lax", "max-age=172800"} <= attrs
        assert "secure" not in attrs  # plain http on loopback

        assert (await client.get("/api/state")).status == 200
        assert (await client.get("/api/search", params={"q": "daft punk"})).status == 200
        assert api.calls[-2:] == [("state", (GUEST_TOKEN,)), ("search", (GUEST_TOKEN, "daft punk"))]
        assert api.calls[0] == ("join", ("Anna", "K1"))

        # https as cloudflared reports it, from the loopback peer: a Secure cookie.
        resp = await client.post(
            "/api/join",
            json={"name": "Ben"},
            headers={**WRITE, "X-Forwarded-Proto": "https"},
        )
        assert "secure" in set_cookies(resp)[0].lower()
        resp = await client.post(
            "/api/join",
            json={"name": "Ben"},
            headers={**WRITE, "Cf-Visitor": '{"scheme":"https"}'},
        )
        assert "secure" in set_cookies(resp)[0].lower()
        # The same headers from a remote peer are not believed.
        resp = await client.post(
            "/api/join",
            json={"name": "Ben"},
            headers={**WRITE, "X-Forwarded-Proto": "https", "X-Test-Peer": "192.168.1.20"},
        )
        assert "secure" not in set_cookies(resp)[0].lower()


async def test_no_cookie_or_a_malformed_one_reaches_the_api_as_none(static_dir: Path) -> None:
    api = FakeApi()
    async with open_guest(static_dir, api) as client:
        await client.get("/api/queue")
        await client.get("/api/queue", headers={"Cookie": f"{GUEST_COOKIE}=a b;"})
        await client.get("/api/queue", headers={"Cookie": f"{GUEST_COOKIE}={'x' * 400}"})
        assert api.calls == [("queue", (None,))] * 3


async def test_writes_need_the_header_a_json_body_and_a_matching_origin(
    static_dir: Path,
) -> None:
    api = FakeApi()
    async with open_guest(static_dir, api) as client:
        port = client.server.port
        assert port is not None
        refused: list[dict[str, Any]] = [
            {"json": {"name": "Anna"}},  # no X-Party
            {"json": {"name": "Anna"}, "headers": {"X-Party": "yes"}},
            {"data": {"name": "Anna"}, "headers": WRITE},  # a form, not JSON
            {"data": '{"name": "Anna"}', "headers": {**WRITE, "Content-Type": "text/plain"}},
            {"json": {"name": "Anna"}, "headers": {**WRITE, "Origin": "https://evil.example"}},
            {"json": {"name": "Anna"}, "headers": {**WRITE, "Origin": "null"}},
            {
                "json": {"name": "Anna"},
                "headers": {**WRITE, "Origin": f"http://127.0.0.1:{port + 1}"},
            },
        ]
        for kwargs in refused:
            resp = await client.post("/api/join", **kwargs)
            assert resp.status == 403, kwargs
            assert (await resp.json())["code"] == "forbidden"
        resp = await client.delete("/api/requests/5")
        assert resp.status == 403
        assert api.calls == []

        # Same host and port, whatever the scheme (the tunnel's page is https).
        for origin in (f"http://127.0.0.1:{port}", f"https://127.0.0.1:{port}"):
            resp = await client.post(
                "/api/join", json={"name": "Anna"}, headers={**WRITE, "Origin": origin}
            )
            assert resp.status == 200, origin
        resp = await client.delete("/api/requests/5", headers=WRITE)
        assert resp.status == 204
        assert api.calls[-1] == ("withdraw", (GUEST_TOKEN, 5))


async def test_malformed_bodies_and_parameters_are_bad_requests(static_dir: Path) -> None:
    api = FakeApi()
    async with open_guest(static_dir, api) as client:
        bad: list[tuple[str, dict[str, Any]]] = [
            ("/api/join", {"data": "{not json", "headers": {"Content-Type": "application/json"}}),
            ("/api/join", {"data": "", "headers": {"Content-Type": "application/json"}}),
            ("/api/join", {"json": ["Anna"]}),
            ("/api/join", {"json": {"name": 5}}),
            ("/api/join", {"json": {"name": "Anna", "admin": True}}),
            ("/api/requests", {"json": {"ref": ""}}),
            ("/api/requests/3/vote", {"json": {"on": "true"}}),
            ("/api/requests/0/vote", {"json": {"on": True}}),
            ("/api/requests/-1/vote", {"json": {"on": True}}),
            ("/api/requests/abc/vote", {"json": {"on": True}}),
        ]
        for path, kwargs in bad:
            headers = {**WRITE, **kwargs.pop("headers", {})}
            resp = await client.post(path, headers=headers, **kwargs)
            assert resp.status == 400, (path, kwargs)
            assert (await resp.json())["code"] == "bad_request"
        for query in ("", "a", "x" * 81):
            resp = await client.get("/api/search", params={"q": query})
            assert resp.status == 400, query
        resp = await client.delete("/api/requests/99999999999999999999", headers=WRITE)
        assert resp.status == 400
        # Past the 16 KiB cap.
        resp = await client.post(
            "/api/requests", json={"ref": "x", "message": "m" * 20_000}, headers=WRITE
        )
        assert resp.status == 413
        assert (await resp.json())["code"] == "bad_request"
        assert api.calls == []

        resp = await client.post("/api/requests/3/vote", json={"on": True}, headers=WRITE)
        assert resp.status == 200
        assert api.calls == [("vote", (None, 3, True))]


async def test_party_errors_map_to_their_status_and_crashes_leak_nothing(
    static_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    api = FakeApi()
    async with open_guest(static_dir, api) as client:
        api.fail = PartyError("cooldown", "Wait a little", retry_after_s=12.2)
        resp = await client.post("/api/requests", json={"ref": "beatport:1"}, headers=WRITE)
        assert resp.status == 429
        assert resp.headers["Retry-After"] == "13"
        assert await resp.json() == {
            "error": "Wait a little",
            "code": "cooldown",
            "retry_after_s": 13,
        }

        api.fail = PartyError("not_joined", "Join first")
        resp = await client.get("/api/queue")
        assert resp.status == 401
        assert "Retry-After" not in resp.headers
        assert (await resp.json())["retry_after_s"] is None

        api.fail = PartyError("unknown_track", "Search again")
        resp = await client.post("/api/requests", json={"ref": "x:1"}, headers=WRITE)
        assert resp.status == 404

        api.fail = RuntimeError("database at C:/private/hub.db is locked")
        with caplog.at_level(logging.ERROR, logger=LOG.name):
            resp = await client.get("/api/queue")
        assert resp.status == 500
        assert await resp.json() == {"error": "Something went wrong", "code": "internal"}
        assert "private" not in resp.headers.get("Content-Type", "")
        assert any(r.exc_info and "locked" in str(r.exc_info[1]) for r in caplog.records)


async def test_rate_limits_per_client_address(static_dir: Path) -> None:
    api = FakeApi()
    # The address's flood ceiling counts every call, pages too.
    async with open_guest(static_dir, api, address_calls_per_minute=3) as client:
        for _ in range(3):
            assert (await client.get("/api/state")).status == 200
        resp = await client.get("/api/state")
        assert resp.status == 429
        assert int(resp.headers["Retry-After"]) >= 1
        body = await resp.json()
        assert body["code"] == "rate_limited" and body["retry_after_s"] >= 1
        assert (await client.get("/")).status == 429  # every call counts
        # Another address has its own allowance.
        assert (await client.get("/api/state", headers={"X-Test-Peer": "10.0.0.7"})).status == 200

    # Calls without a guest cookie share the address's anonymous allowance; pages do not
    # count against it.
    async with open_guest(static_dir, api, anonymous_calls_per_minute=2) as client:
        for _ in range(2):
            assert (await client.get("/api/state")).status == 200
        assert (await client.get("/api/state")).status == 429
        assert (await client.get("/")).status == 200

    async with open_guest(static_dir, api, joins_per_minute=1) as client:
        assert (await client.post("/api/join", json={"name": "A"}, headers=WRITE)).status == 200
        resp = await client.post("/api/join", json={"name": "B"}, headers=WRITE)
        assert resp.status == 429
        assert int(resp.headers["Retry-After"]) >= 1
        assert (await client.get("/api/state")).status == 200  # other calls still go


async def test_guests_behind_one_address_each_have_their_own_allowance(static_dir: Path) -> None:
    """A venue's Wi-Fi is one public address: each guest's cookie gets its own budget."""
    api = FakeApi()
    office = {"Cf-Connecting-IP": "198.51.100.10"}
    async with open_guest(static_dir, api, calls_per_minute=2) as client:
        for guest in ("A" * 32, "B" * 32):
            jar = {"Cookie": f"party_guest={guest}", **office}
            for _ in range(2):
                assert (await client.get("/api/queue", headers=jar)).status == 200
            assert (await client.get("/api/queue", headers=jar)).status == 429
        # Without a cookie: the anonymous allowance, untouched by the guests' calls.
        assert (await client.get("/api/state", headers=office)).status == 200


async def test_cf_connecting_ip_is_trusted_from_a_loopback_peer_only(static_dir: Path) -> None:
    def via(cf_ip: str, peer: str | None = None) -> dict[str, str]:
        headers = {"Cf-Connecting-IP": cf_ip}
        if peer:
            headers["X-Test-Peer"] = peer
        return headers

    async with open_guest(static_dir, FakeApi(), address_calls_per_minute=2) as client:
        # cloudflared on this computer: each guest behind it has an allowance.
        for _ in range(2):
            assert (await client.get("/api/state", headers=via("203.0.113.1"))).status == 200
        assert (await client.get("/api/state", headers=via("203.0.113.1"))).status == 429
        assert (await client.get("/api/state", headers=via("203.0.113.2"))).status == 200
        # Not an address: the loopback peer's own allowance.
        assert (await client.get("/api/state", headers=via("not-an-ip"))).status == 200

        # A LAN client cannot pick an allowance by sending the header itself.
        peer = "192.168.1.20"
        for cf_ip in ("203.0.113.3", "203.0.113.4"):
            assert (await client.get("/api/state", headers=via(cf_ip, peer))).status == 200
        assert (await client.get("/api/state", headers=via("203.0.113.5", peer))).status == 429


def test_rate_limiter_refills_and_stays_bounded() -> None:
    now = [0.0]
    limiter = RateLimiter(2, 60.0, max_keys=3, clock=lambda: now[0])
    assert limiter.take("a") == 0.0
    assert limiter.take("a") == 0.0
    assert limiter.take("a") == pytest.approx(30.0)
    now[0] = 30.0
    assert limiter.take("a") == 0.0  # one call back after 30 s
    for key in ("b", "c", "d", "e"):
        limiter.take(key)
    assert len(limiter) <= 3
    now[0] = 1000.0
    limiter.take("f")
    assert len(limiter) == 1  # idle buckets are pruned

    assert (
        rate_key("2001:db8:1:2:aaaa::1") == rate_key("2001:db8:1:2:bbbb::9") == "2001:db8:1:2::/64"
    )
    assert rate_key("::ffff:203.0.113.9") == "203.0.113.9"
    assert rate_key("203.0.113.9") == "203.0.113.9"


# --------------------------------------------------------------------------------------
# DJ server
# --------------------------------------------------------------------------------------


async def test_dj_link_signs_in_with_a_cookie(static_dir: Path) -> None:
    api = FakeApi()
    async with open_dj(static_dir, api) as client:
        resp = await client.get("/dj")
        assert resp.status == 401
        assert "hub run" in await resp.text()
        assert resp.headers["Content-Security-Policy"] == CSP

        resp = await client.get("/dj", params={"t": "wrong-token-123456"}, allow_redirects=False)
        assert resp.status == 401
        assert set_cookies(resp) == []

        resp = await client.get("/dj", params={"t": DJ_TOKEN}, allow_redirects=False)
        assert resp.status == 303
        assert resp.headers["Location"] == "/dj"
        (cookie,) = set_cookies(resp)
        assert cookie.startswith(f"{DJ_COOKIE}={DJ_TOKEN};")
        attrs = {part.strip().lower() for part in cookie.split(";")[1:]}
        assert {"httponly", "path=/dj", "samesite=strict"} <= attrs

        resp = await client.get("/dj")
        assert resp.status == 200
        assert "dj page" in await resp.text()
        assert resp.headers["Cache-Control"] == "no-store"
        assert (await client.get("/dj/poster")).status == 200
        resp = await client.get("/dj/assets/dj.js")
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "text/javascript; charset=utf-8"
        assert resp.headers["Cache-Control"].startswith("private")
        assert (await client.get("/dj/assets/..%2Fguest%2Fapp.js")).status == 404

        resp = await client.get("/dj/api/state", params={"reference": "beatport:9"})
        assert resp.status == 200
        assert (await resp.json())["session"]["code"] == "ABCD1234"
        assert api.calls[-1] == ("dj_state", ("beatport:9",))

        body = {"action": "decline", "note": "not tonight"}
        assert (await client.post("/dj/api/requests/3", json=body)).status == 403  # no X-Party
        resp = await client.post("/dj/api/requests/3", json=body, headers=WRITE)
        assert resp.status == 200
        assert api.calls[-1] == ("dj_request", (3, "decline", "not tonight"))
        resp = await client.post("/dj/api/requests/3", json={"action": "nuke"}, headers=WRITE)
        assert resp.status == 400
        resp = await client.post("/dj/api/guests/abc123", json={"action": "block"}, headers=WRITE)
        assert resp.status == 200
        assert api.calls[-1] == ("dj_guest", ("abc123", "block"))
        resp = await client.post(
            "/dj/api/session", json={"action": "announce", "text": "Last call"}, headers=WRITE
        )
        assert resp.status == 200
        assert api.calls[-1] == ("dj_session", ("announce", "Last call"))
        resp = await client.post(
            "/dj/api/session",
            json={"action": "pause"},
            headers={**WRITE, "Origin": "http://evil.example"},
        )
        assert resp.status == 403


async def test_dj_api_needs_the_token(static_dir: Path) -> None:
    api = FakeApi()
    async with open_dj(static_dir, api) as client:
        for path in ("/dj/api/state", "/dj/api/qr.svg", "/dj/api/export.csv", "/dj/api/nothing"):
            resp = await client.get(path)
            assert resp.status == 403, path
            assert (await resp.json())["code"] == "forbidden"
        assert (await client.get("/dj/assets/dj.js")).status == 403
        resp = await client.get("/dj/poster")
        assert resp.status == 401
        assert "hub run" in await resp.text()
        wrong = {"Authorization": "Bearer not-the-token-0000"}
        assert (await client.get("/dj/api/state", headers=wrong)).status == 403
        resp = await client.post("/dj/api/session", json={"action": "pause"}, headers=WRITE)
        assert resp.status == 403
        assert api.calls == []

        bearer = {"Authorization": f"Bearer {DJ_TOKEN}"}
        assert (await client.get("/dj/api/state", headers=bearer)).status == 200
        assert (await client.get("/dj/api/nothing", headers=bearer)).status == 404


async def test_dj_server_refuses_cloudflare_proxies_and_remote_clients(static_dir: Path) -> None:
    bearer = {"Authorization": f"Bearer {DJ_TOKEN}"}
    async with open_dj(static_dir, FakeApi()) as client:
        assert (await client.get("/dj/api/state", headers=bearer)).status == 200
        refused: list[dict[str, str]] = [
            {"Cf-Ray": "8a1b2c3d4e5f-AMS"},
            {"Cf-Connecting-IP": "203.0.113.9"},
            {"Cdn-Loop": "cloudflare"},
            {"X-Forwarded-For": "203.0.113.9"},
            {"X-Test-Peer": "192.168.1.20"},
            {"Host": "evil.example:8771"},  # DNS rebinding
            {"Host": "[::1"},
        ]
        for extra in refused:
            resp = await client.get("/dj/api/state", headers={**bearer, **extra})
            assert resp.status == 403, extra
            assert (await resp.json())["code"] == "forbidden"
        resp = await client.get(
            "/dj", params={"t": DJ_TOKEN}, headers={"Cf-Ray": "x"}, allow_redirects=False
        )
        assert resp.status == 403
        assert set_cookies(resp) == []


async def test_dj_qr_code_and_csv_export(static_dir: Path) -> None:
    api = FakeApi()
    bearer = {"Authorization": f"Bearer {DJ_TOKEN}"}
    async with open_dj(static_dir, api) as client:
        resp = await client.get("/dj/api/qr.svg", headers=bearer)
        assert resp.status == 404
        assert (await resp.json())["code"] == "not_found"

        api.link = LINK
        resp = await client.get("/dj/api/qr.svg", headers=bearer)
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "image/svg+xml; charset=utf-8"
        assert resp.headers["Cache-Control"] == "no-store"
        assert "viewBox" in await resp.text()

        resp = await client.get("/dj/api/export.csv", headers=bearer)
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "text/csv; charset=utf-8"
        disposition = resp.headers["Content-Disposition"]
        assert re.fullmatch(r'attachment; filename="requests-\d{4}-\d{2}-\d{2}\.csv"', disposition)
        raw = await resp.read()
        assert raw.decode("utf-8-sig") == api.csv  # with a BOM, for Excel


async def test_servers_bind_answer_and_stop(static_dir: Path) -> None:
    api = FakeApi()
    guest = GuestServer(api, config=PartyConfig(), log=LOG, static_dir=static_dir)
    dj = DjServer(api, config=PartyConfig(), log=LOG, static_dir=static_dir)
    guest_port = await guest.start(["127.0.0.1", "127.0.0.1"], 0)
    dj_port = await dj.start(0)
    try:
        assert guest_port > 0 and dj_port > 0 and guest_port != dj_port
        assert guest.port == guest_port
        with pytest.raises(RuntimeError):
            await guest.start(["127.0.0.1"], 0)
        async with ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{guest_port}/") as resp:
                assert resp.status == 200
            async with session.get(f"http://127.0.0.1:{dj_port}/dj") as resp:
                assert resp.status == 401
    finally:
        await guest.stop()
        await dj.stop()
    await guest.stop()  # idempotent
    await dj.stop()


# --------------------------------------------------------------------------------------
# QR codes
# --------------------------------------------------------------------------------------


def test_qr_svg_is_a_scalable_standalone_document() -> None:
    svg = qr_svg(LINK)
    assert svg.startswith("<?xml")
    head = svg[: svg.index(">", svg.index("<svg")) + 1]
    assert 'xmlns="http://www.w3.org/2000/svg"' in head
    assert "viewBox=" in head
    assert "width=" not in head and "height=" not in head
    assert 'fill="#fff"' in svg and 'stroke="#000"' in svg
    assert "<script" not in svg


def test_qr_terminal_is_half_block_text() -> None:
    text = qr_terminal(LINK)
    lines = text.split("\n")
    assert not text.endswith("\n")
    assert len({len(line) for line in lines}) == 1  # a rectangle
    assert set(text) <= {"█", "▀", "▄", " ", "\n"}
    assert "▀" in text and "▄" in text
    # Two module rows per line: about half as many lines as columns.
    assert len(lines) <= len(lines[0]) // 2 + 1
