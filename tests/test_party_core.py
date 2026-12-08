"""Party mode in the hub core and in ``hub run`` (docs/party.md, "How it fits in the hub").

- ``HubCore`` with a fake ``RequestsSource`` (the world of ``tests/test_service.py``): the
  Requests playlist first in the tree, its rows in queue order with the party's text in
  the comment column, loads reported to the party, and ``PartyCore`` (acquire,
  availability, change announcements).
- ``hub/main.py``: the tools ``hub run`` ensures, ``--party``, the tunnel secret, and
  ``_start_party`` against stand-ins for the party modules (no sockets, no cloudflared).
"""

from __future__ import annotations

import contextlib
import logging
import sys
import types
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

import hub.main as main
from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.models import TrackFilter
from hub.core.service import HubCore
from hub.core.sources import TrackSources
from hub.core.tree import REQUESTS_REF, parse_hub_ref
from hub.party.models import (
    Availability,
    PartyCore,
    PlayerRow,
    RequestsSource,
    TunnelStatus,
)
from hub.resolve.chain import PrepareOutcome
from hub.storage.secrets import SecretsStore, env_var_name
from tests.fakes import FakeClock, sample_track
from tests.test_service import (
    FakeSource,
    World,
    keys,
    next_matching,
    running,
    standard_config,
)
from tests.test_tree import LOG

# --------------------------------------------------------------------------------------
# The core
# --------------------------------------------------------------------------------------


class FakeParty:
    """A ``RequestsSource`` whose rows the test sets; ``fail`` makes every call raise."""

    def __init__(self, rows: Sequence[PlayerRow] = ()) -> None:
        self.rows = list(rows)
        self.loaded: list[tuple[str, str | None]] = []
        self.fail = False

    async def player_list(self) -> list[PlayerRow]:
        if self.fail:
            raise RuntimeError("the party broke")
        return list(self.rows)

    async def player_count(self) -> int:
        if self.fail:
            raise RuntimeError("the party broke")
        return len(self.rows)

    async def on_loaded(self, ref: str, peer: str | None) -> None:
        self.loaded.append((ref, peer))
        if self.fail:
            raise RuntimeError("the party broke")


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[World]:
    async with running(tmp_path) as w:
        yield w


async def party_tree_head(world: World) -> list[tuple[str, int | None]]:
    await world.settle()
    return [(n.title, n.track_count) for n in (await world.tree())[:3]]


def test_the_requests_ref() -> None:
    hub_ref = parse_hub_ref(REQUESTS_REF)
    assert hub_ref is not None and hub_ref.kind == "requests"
    assert parse_hub_ref(REQUESTS_REF + "/x") is None


async def test_requests_come_first_only_during_a_party(world: World) -> None:
    # Structural check: HubCore is the party's PartyCore, FakeParty a RequestsSource.
    core: PartyCore = world.core
    source: RequestsSource = FakeParty()
    assert core is world.core and source is not None
    assert (await world.tree())[0].title == "Search History"
    party = FakeParty([PlayerRow("youtube:pl:1#0"), PlayerRow("youtube:pl:1#1")])
    feed = world.core.subscribe_changes()
    world.core.set_party(party, title="  Requests\x00 ")
    assert await party_tree_head(world) == [
        ("Requests", 2),
        ("Search History", None),
        ("Wanted", 0),
    ]
    await next_matching(feed, lambda b: b.hierarchy_changed)
    head = (await world.tree())[0]
    assert await world.stack.ids.resolve(head.wire_id) == ("node", REQUESTS_REF)
    # A party that fails keeps its playlist, empty: never a broken tree.
    party.fail = True
    world.core.party_changed()
    assert (await party_tree_head(world))[0] == ("Requests", 0)
    assert await world.listed(REQUESTS_REF) == []
    world.core.set_party(None, title="Requests")
    assert (await party_tree_head(world))[0][0] == "Search History"


async def test_the_requests_list_in_queue_order_with_the_party_comment_first(
    world: World,
) -> None:
    rows = await world.listed("youtube/pl:1")  # into the catalog
    refs = [r.ref for r in rows]
    assert rows[0].comment == "[YT]"
    party = FakeParty(
        [
            PlayerRow(refs[3], "NEXT · 3 votes · Anna, Tom +1 · for Jan!"),
            PlayerRow(refs[0]),
            PlayerRow("youtube:never-listed", "fetching · Ben"),  # not in the catalog
            PlayerRow(refs[1], "fetching\x00·\u202e Ben\n"),  # guests wrote part of it
        ]
    )
    world.core.set_party(party, title="Requests")
    listed = await world.listed(REQUESTS_REF)
    assert keys(listed) == ["pl:1#3", "pl:1#0", "pl:1#1"]
    assert [r.comment for r in listed] == [
        "NEXT · 3 votes · Anna, Tom +1 · for Jan! · [YT]",
        "[YT]",
        "fetching · Ben · [YT]",
    ]
    # Engine's BPM Match filter works on the list (pl:1#3 has 123 BPM).
    matched = await world.listed(REQUESTS_REF, filters=[TrackFilter(field="bpm", values=["123"])])
    assert keys(matched) == ["pl:1#3"]


async def test_track_loading_tells_the_party(world: World) -> None:
    party = FakeParty()
    world.core.set_party(party, title="Requests")
    rows = await world.listed("local/all")
    await world.core.track_loading(rows[1].wire_id, peer="10.0.0.9")
    assert party.loaded == [(rows[1].ref, "10.0.0.9")]
    party.fail = True
    await world.core.track_loading(rows[2].wire_id, peer=None)  # never raises
    assert party.loaded[-1] == (rows[2].ref, None)


async def test_party_acquire(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Queued at once even with prepare_on_wanted off: a guest is waiting for it.
    config = standard_config(resolve={"prepare_on_wanted": False})
    async with running(tmp_path, config=config) as w:
        owned = sample_track("local", "owned", playable=True)
        assert await w.core.party_acquire(owned) == Availability("ready")
        assert w.chain.resolve_calls == []
        assert await w.catalog.context_of(owned.ref) == REQUESTS_REF

        cached = sample_track("youtube", "cached")
        w.chain.hits[cached.ref] = ("ytdlp", FakeSource())
        assert await w.core.party_acquire(cached) == Availability("ready")
        ref, budget = w.chain.resolve_calls[-1]
        assert ref == cached.ref and 0 < budget <= 1.0  # [eaas] resolve_budget_ms
        assert await w.wanted.get(cached.ref) is None
        await w.stack.bg.wait_idle(timeout=5.0)
        assert await TrackSources(w.stack.db, w.stack.clock).get(cached.ref) == "ytdlp"

        remote = sample_track("beatport", "123")
        assert await w.core.party_acquire(remote) == Availability("fetching")
        entry = await w.wanted.get(remote.ref)
        assert entry is not None and entry.status == "wanted" and entry.context == REQUESTS_REF
        assert [t.ref for t in w.chain.enqueued] == [remote.ref]
        assert await w.catalog.get(remote.ref) == remote

        async def broken(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("disk full")

        monkeypatch.setattr(w.catalog, "put_many", broken)
        assert await w.core.party_acquire(sample_track("youtube", "x")) == Availability("unknown")


async def test_party_availability_maps_wanted(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    owned = sample_track("local", "owned", playable=True)
    sourced, wanted, preparing, failed, resolved, unknown = (
        sample_track("youtube", key)
        for key in ("sourced", "wanted", "preparing", "failed", "resolved", "unknown")
    )
    await TrackSources(world.stack.db, world.stack.clock).record(sourced.ref, "ytdlp")
    for track in (wanted, preparing, failed, resolved):
        await world.wanted.add(track.ref, context=None)
    await world.wanted.set_status(preparing.ref, "preparing", "ytdlp: HTTP 503")
    await world.wanted.set_status(failed.ref, "failed", "no match\x00 found")
    await world.wanted.set_status(resolved.ref, "resolved")
    tracks = [owned, sourced, wanted, preparing, failed, resolved, unknown]
    assert await world.core.party_availability(tracks) == {
        owned.ref: Availability("ready"),
        sourced.ref: Availability("ready"),
        wanted.ref: Availability("fetching"),
        preparing.ref: Availability("fetching"),
        failed.ref: Availability("failed", "no match found"),
        resolved.ref: Availability("ready"),
        unknown.ref: Availability("unknown"),
    }

    async def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("database is locked")

    monkeypatch.setattr(world.stack.db, "fetchall", broken)
    after = await world.core.party_availability(tracks)  # never raises
    assert after[owned.ref] == Availability("ready")
    assert {after[t.ref] for t in tracks[1:]} == {Availability("unknown")}


async def test_party_changes_refresh_the_requests_list(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    refs = [r.ref for r in await world.listed("youtube/pl:1")]
    party = FakeParty([PlayerRow(ref) for ref in refs[:2]])
    world.core.set_party(party, title="Requests")
    assert (await party_tree_head(world))[0] == ("Requests", 2)
    requests_id = await world.node_id(REQUESTS_REF)
    feed = world.core.subscribe_changes()

    party.rows.append(PlayerRow(refs[2]))
    world.core.party_changed()
    batch = await next_matching(feed, lambda b: requests_id in b.playlist_ids)
    assert not batch.hierarchy_changed  # a count is no hierarchy change
    assert (await party_tree_head(world))[0] == ("Requests", 3)

    # Acquisition results change what a request's row says: the list is refreshed (for
    # the party's tracks only).
    track = sample_track("youtube", "abc")
    outcome = PrepareOutcome(refs[0], "retrying", "ytdlp", "HTTP 503", 1, None)
    await world.core.on_prepare_outcome(track, outcome)
    await next_matching(feed, lambda b: requests_id in b.playlist_ids)
    # The party's own wording, and the provider's display name for it.
    assert world.core.provider_title("youtube") == "YouTube"
    assert world.core.provider_title("nosuch") == "nosuch"
    assert await world.core.party_lookup(refs[0]) is not None
    assert await world.core.party_lookup("youtube:\ud800") is None


# --------------------------------------------------------------------------------------
# hub run
# --------------------------------------------------------------------------------------


def party_config(**party: Any) -> HubConfig:
    return HubConfig.model_validate({"party": {"enabled": True, **party}})


def test_tools_needed() -> None:
    assert main.tools_needed(HubConfig()) == []
    assert main.tools_needed(party_config()) == ["cloudflared"]
    assert main.tools_needed(party_config(tunnel={"mode": "off"})) == []
    assert main.tools_needed(party_config(tunnel={"binary": "C:/tools/cf.exe"})) == []
    both = HubConfig.model_validate(
        {"party": {"enabled": True}, "resolve": {"order": ["local", "ytmatch"]}}
    )
    assert main.tools_needed(both) == ["ffmpeg", "deno", "cloudflared"]
    assert main.tools_for_resolvers(both) == ["ffmpeg", "deno"]  # unchanged


def test_hub_run_party_and_the_tunnel_secret() -> None:
    args = main.build_parser().parse_args(["run", "--party"])
    assert args.party is True
    assert main.build_parser().parse_args(["run"]).party is False
    config = HubConfig()
    on = main.with_party(config)
    assert on.party.enabled and not config.party.enabled
    assert "party.tunnel_token" in main.HUB_SECRETS
    env = main.edge_base_environment({"PATH": "/bin", "PARTY_TUNNEL_TOKEN": "secret"})
    assert env == {"PATH": "/bin"}


class PartyFakes:
    """Stand-ins for ``hub.party.service``, ``web``, ``tunnel`` and ``qr`` with the
    contract's constructor signatures; ``events`` records what ran, in order."""

    DJ_TOKEN: ClassVar[str] = "dj-token-0123456789abcdef"

    def __init__(self, *, guest_fails: bool = False) -> None:
        self.events: list[str] = []
        self.guest_fails = guest_fails
        self.service: Any = None
        self.tunnel: Any = None
        self.guest_hosts: list[str] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fakes = self

        class PartyService:
            def __init__(
                self,
                *,
                config: HubConfig,
                db: Any,
                core: Any,
                registry: Any,
                clock: Any,
                log: logging.Logger,
            ) -> None:
                self.config = config
                self.status: TunnelStatus | None = None
                self.urls: tuple[str, str | None] | None = None
                fakes.service = self

            async def start(self) -> None:
                fakes.events.append("service start")

            async def stop(self) -> None:
                fakes.events.append("service stop")

            async def dj_token(self) -> str:
                return fakes.DJ_TOKEN

            async def guest_link(self) -> str | None:
                url = self.status.url if self.status is not None else None
                return f"{url}/?k=CODE" if url else None

            def set_tunnel(self, status: TunnelStatus) -> None:
                self.status = status

            def set_local_urls(self, local: str, lan: str | None) -> None:
                self.urls = (local, lan)

            async def player_list(self) -> list[PlayerRow]:
                return []

            async def player_count(self) -> int:
                return 0

            async def on_loaded(self, ref: str, peer: str | None) -> None:
                return None

        class GuestServer:
            def __init__(self, api: Any, *, config: Any, log: logging.Logger) -> None:
                assert api is fakes.service

            async def start(self, hosts: Sequence[str], port: int) -> int:
                fakes.events.append(f"guest start {port}")
                fakes.guest_hosts = list(hosts)
                if fakes.guest_fails:
                    raise OSError("port 8770 is in use")
                return 18770

            async def stop(self) -> None:
                fakes.events.append("guest stop")

        class DjServer:
            def __init__(self, api: Any, *, config: Any, log: logging.Logger) -> None:
                assert api is fakes.service

            async def start(self, port: int) -> int:
                fakes.events.append(f"dj start {port}")
                return 18771

            async def stop(self) -> None:
                fakes.events.append("dj stop")

        class Tunnel:
            def __init__(
                self,
                *,
                config: Any,
                origin_url: str,
                token: str | None,
                find_binary: Callable[[], Sequence[str] | None],
                on_change: Callable[[TunnelStatus], None],
                log: logging.Logger,
                env: Mapping[str, str] | None = None,
                config_file: Any = None,
            ) -> None:
                self.origin_url = origin_url
                self.token = token
                self.find_binary = find_binary
                self.on_change = on_change
                self.env = env
                self.config_file = config_file
                fakes.tunnel = self

            async def start(self) -> None:
                fakes.events.append("tunnel start")
                self.on_change(TunnelStatus(mode="named", state="starting"))
                url = "https://requests.example.com"
                self.on_change(TunnelStatus(mode="named", state="up", url=url))
                self.on_change(TunnelStatus(mode="named", state="up", url=url))  # no news

            async def stop(self) -> None:
                fakes.events.append("tunnel stop")

        def find_cloudflared(config: HubConfig) -> list[str] | None:
            return ["cloudflared"]

        def qr_terminal(data: str) -> str:
            return f"<QR {data}>"

        modules: dict[str, dict[str, Any]] = {
            "hub.party.service": {"PartyService": PartyService},
            "hub.party.web": {"GuestServer": GuestServer, "DjServer": DjServer},
            "hub.party.tunnel": {"Tunnel": Tunnel, "find_cloudflared": find_cloudflared},
            "hub.party.qr": {"qr_terminal": qr_terminal},
        }
        for name, members in modules.items():
            module = types.ModuleType(name)
            for attr, value in members.items():
                setattr(module, attr, value)
            monkeypatch.setitem(sys.modules, name, module)


class FakeCore:
    def __init__(self, events: list[str]) -> None:
        self.events = events

    def set_party(self, source: RequestsSource | None, *, title: str) -> None:
        self.events.append(f"set_party {'on' if source is not None else 'off'} {title}")


async def start_party(
    tmp_path: Path, config: HubConfig, fakes: PartyFakes
) -> tuple[main._Party | None, contextlib.AsyncExitStack, BackgroundTasks]:
    secrets = SecretsStore(tmp_path, use_keyring=False)
    await secrets.set("party.tunnel_token", "tunnel-token-0123456789")
    server = config.server.model_copy(update={"data_dir": str(tmp_path)})
    config = config.model_copy(update={"server": server})
    background = BackgroundTasks(LOG)
    stack = contextlib.AsyncExitStack()
    stack.push_async_callback(background.close)
    party = await main._start_party(
        config,
        stack,
        core=cast(Any, FakeCore(fakes.events)),
        db=cast(Any, None),
        registry=cast(Any, None),
        secrets=secrets,
        background=background,
        clock=FakeClock(),
    )
    return party, stack, background


async def test_start_party(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv(env_var_name("party.tunnel_token"), raising=False)
    monkeypatch.setattr(main, "_lan_address", lambda: "192.168.1.20")
    fakes = PartyFakes()
    fakes.install(monkeypatch)
    config = party_config(lan=True, tunnel={"mode": "named", "hostname": "requests.example.com"})
    caplog.set_level(logging.INFO)
    party, stack, background = await start_party(tmp_path, config, fakes)
    async with stack:
        assert party is not None and (party.guest_port, party.dj_port) == (18770, 18771)
        assert party.service is fakes.service
        service = cast(Any, party.service)
        # The Requests playlist before the servers, the servers before the tunnel.
        assert fakes.events == [
            "service start",
            "set_party on Requests",
            "guest start 8770",
            "dj start 8771",
            "tunnel start",
        ]
        assert fakes.guest_hosts == ["0.0.0.0"]  # lan without server.bind_ip
        assert service.urls == ("http://127.0.0.1:18770", "http://192.168.1.20:18770")
        tunnel = fakes.tunnel
        assert tunnel.origin_url == "http://127.0.0.1:18770"
        assert tunnel.token == "tunnel-token-0123456789"
        assert tunnel.find_binary() == ["cloudflared"]
        assert tunnel.env is not None and "PARTY_TUNNEL_TOKEN" not in tunnel.env
        assert service.status.state == "up"
        await background.wait_idle(timeout=5.0)
        err = capsys.readouterr().err
        # stderr is no terminal here: the DJ link goes into a file, not onto stderr.
        dj_link = f"http://127.0.0.1:18771/dj?t={PartyFakes.DJ_TOKEN}"
        assert dj_link not in err
        link_file = tmp_path / "party" / "dj-link.txt"
        assert link_file.read_text("utf-8") == f"{dj_link}\n"
        assert tunnel.config_file == tmp_path / "party" / "cloudflared.yml"
        link = "https://requests.example.com/?k=CODE"
        assert err.count(f"<QR {link}>") == 1  # announced once per new address
        assert link in caplog.text
        for secret in (PartyFakes.DJ_TOKEN, "tunnel-token-0123456789"):
            assert secret not in caplog.text
    assert fakes.events[5:] == [
        "tunnel stop",
        "dj stop",
        "guest stop",
        "set_party off Requests",
        "service stop",
    ]


async def test_a_party_that_fails_to_start_costs_only_the_party(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fakes = PartyFakes(guest_fails=True)
    fakes.install(monkeypatch)
    party, stack, _background = await start_party(tmp_path, party_config(), fakes)
    async with stack:
        assert party is None
        assert "party mode could not start" in caplog.text
        assert fakes.guest_hosts == ["127.0.0.1"]
        # What did start is stopped again at once, in reverse order.
        assert fakes.events == [
            "service start",
            "set_party on Requests",
            "guest start 8770",
            "guest stop",
            "set_party off Requests",
            "service stop",
        ]
    assert fakes.events[6:] == []  # and not twice at shutdown
