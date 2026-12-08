"""Hub configuration: one TOML file, validated with pydantic.

Secrets never live here: Beatport credentials and tokens come from the environment, the OS
keyring or the secrets file (``storage/secrets.py``).

Provider sections (``[providers.<id>]``) stay raw dicts in ``HubConfig.providers``; the
registry validates each one against that provider's own ``config_model``, so a typo in one
provider's section disables only that provider.
"""

from __future__ import annotations

import ipaddress
import logging
import os
import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from hub.core.musickeys import KeyFormat
from hub.tools.manager import ToolsSettings

CONFIG_ENV = "HUB_CONFIG"

_log = logging.getLogger(__name__)


class _Section(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ServerConfig(_Section):
    # Advertised in discovery; every listener binds here. None: pick the address of the
    # interface that routes to the LAN (works on single-homed hosts only).
    bind_ip: ipaddress.IPv4Address | None = None
    display_name: str = "Hub"  # name on the Live 4's source picker and the library title
    # Clients allowed to use discovery, gRPC and HTTP. Empty: allow every client (logged).
    allow_clients: list[ipaddress.IPv4Network] = Field(default_factory=list)
    data_dir: Path = Path("data")
    library_id: str = "engine-link-hub"
    # gRPC 50010 and HTTP 50020 are fixed, not configurable (hub-edge's defaults).


class SearchConfig(_Section):
    deadline_ms: int = 2500  # overall SearchTracks budget for the provider fan-out
    max_results: int = 60
    provider_priority: list[str] = Field(
        default_factory=lambda: ["local", "engine", "beatport", "spotify", "youtube"]
    )
    min_query_chars: int = 2
    # SearchTracks carries page_size, but Engine DJ streams every page of the results
    # (the edge pages them), so a search returns up to max_results rows by default.
    honor_page_size: bool = False
    late_result_timeout_s: float = 30.0  # how long late providers may keep running
    history_size: int = 50  # Search History keeps this many queries
    # A query that extends (or is extended by) the newest history entry within this window
    # replaces it, so typing "da", "daf", "daft" leaves one entry, not three.
    coalesce_window_s: float = 10.0
    dedupe_duration_tolerance_ms: int = 2000
    # Duplicates collapse within one provider only: the same track from Spotify, YouTube
    # and Beatport is three rows, each with its own tag. true: merge them into one row
    # (the owned copy, else the best provider_priority one).
    cross_provider_dedupe: bool = False
    # A query goes into Search History only once it has settled: no newer search for this
    # long, or a track loaded or opened. Players search on every keystroke, and every new
    # history entry reshapes the folder tree. 0: record every search at once.
    history_settle_ms: int = 1500
    # Providers that answer from this machine; they are asked at once. The others (remote
    # catalogs) are asked only after remote_debounce_ms, so a keystroke the player
    # supersedes within that time never reaches them. 0: ask every provider at once.
    local_providers: list[str] = Field(default_factory=lambda: ["local", "engine"])
    remote_debounce_ms: int = 300
    # Rows one provider may place before the other providers' rows; its further rows go
    # to the end of the list (where max_results usually cuts them). Owned (playable)
    # rows are never capped. 0: no cap.
    max_per_provider: int = 20
    # "yt: daft punk" searches YouTube only. Prefix (case-insensitive, without the colon)
    # -> provider id. Every running provider's id and tag ("youtube:", "yt:") work too.
    provider_prefixes: dict[str, str] = Field(
        default_factory=lambda: {
            "yt": "youtube",
            "youtube": "youtube",
            "bp": "beatport",
            "beatport": "beatport",
            "sp": "spotify",
            "spotify": "spotify",
            "local": "local",
        }
    )

    @field_validator("provider_prefixes")
    @classmethod
    def _fold_prefixes(cls, value: dict[str, str]) -> dict[str, str]:
        out: dict[str, str] = {}
        for prefix, provider in value.items():
            key = prefix.strip().removesuffix(":").strip().casefold()
            if not key or not provider.strip():
                raise ValueError(f"empty search prefix or provider: {prefix!r} = {provider!r}")
            out[key] = provider.strip()
        return out


class BrowseConfig(_Section):
    deadline_ms: int = 2500  # GetTracks budget when a provider has to be called
    # The edge pages every list itself, as Engine DJ does (page_size 25 from the SC LIVE 4,
    # ceil(N/25) GetTracksResponse messages), so a list needs no splitting for the
    # protocol's sake. The cap only bounds what one list may cost; playlists bigger than
    # it can still be split into numbered parts in the tree.
    max_tracks_per_list: int = 5000
    split_large_playlists: bool = False
    # Engine's collection (GetTracks for playlist "" or "0", the first view after the
    # source is selected): this node ref's list. Empty: the collection is empty.
    collection: str = "local/all"
    # GetTracks carries page_size but no offset, and Engine DJ streams every page; capping
    # a list at page_size would cut it short.
    honor_page_size: bool = False
    # Order of the provider folders after Search History, Wanted and History; unlisted
    # providers follow alphabetically.
    provider_order: list[str] = Field(
        default_factory=lambda: ["local", "engine", "youtube", "spotify", "beatport"]
    )
    artwork_rows: int = 50  # only the first N rows of a list carry artwork bytes
    artwork_budget_ms: int = 800  # time a list may spend fetching missing thumbnails
    tree_refresh_s: int = 3600
    max_tree_depth: int = 6
    max_tree_nodes_per_provider: int = 2000


class DisplayConfig(_Section):
    # Where the provider tag ("[YT] ") goes, and its format.
    tag_field: Literal["title", "artist", "comment", "none"] = "comment"
    tag_format: str = "[{tag}] "
    # Appended to the comment once a track's audio source is known ("[SP] ← YT"): {source}
    # is YT, BP, local, ... (display.SOURCE_LABELS). Empty: the source is not shown.
    source_format: str = " ← {source}"
    key_format: KeyFormat = "camelot"


class HistoryConfig(_Section):
    """``[history]``: the History folder, the tracks players loaded onto their decks, one
    playlist per day, grouped per month (``hub/core/plays.py``)."""

    # Local time ("HH:MM") a day starts at: a load before it counts for the day before, so
    # a gig past midnight stays one playlist.
    day_starts_at: str = "06:00"
    # The same track loaded again on the same player within this many seconds (a reload)
    # is not listed again. 0: list every load.
    dedupe_window_s: float = Field(default=120.0, ge=0)
    # Keep the loads of the last N days (today included). 0: keep them forever.
    keep_days: int = Field(default=0, ge=0)

    @field_validator("day_starts_at")
    @classmethod
    def _clock_time(cls, value: str) -> str:
        hours, sep, minutes = value.strip().partition(":")
        if not (
            sep
            and hours.isascii()
            and hours.isdigit()
            and minutes.isascii()
            and minutes.isdigit()
            and len(minutes) == 2
            and int(hours) < 24
            and int(minutes) < 60
        ):
            raise ValueError(f"day_starts_at must be HH:MM (00:00 to 23:59), got {value!r}")
        return f"{int(hours):02d}:{minutes}"


class CacheConfig(_Section):
    ttl_search_s: int = 24 * 3600
    ttl_charts_s: int = 6 * 3600
    ttl_library_s: int = 3600
    ttl_lookup_s: int = 7 * 24 * 3600
    ttl_artwork_s: int = 30 * 24 * 3600
    # How long stale entries stay usable when a provider cannot refresh them.
    stale_grace_s: int = 30 * 24 * 3600
    memory_items: int = 512


# [eaas] keys only the retired Python edge read (archived 2026-10-25). Old config files
# still carry them: they are dropped with a warning instead of failing extra="forbid".
REMOVED_EAAS_KEYS = frozenset(
    {
        "discovery_reply",
        "gettrack_miss_status",
        "event_stream_mode",
        "record_dir",
        "max_message_bytes",
    }
)


class EaasConfig(_Section):
    # Announced in discovery by hub-edge (HUB_EDGE_VERSION). The hardware-tested sources
    # send "1.0.0" and "0.2.7", so Engine does not appear to check it.
    software_version: str = "1.0.0"
    # TrackBlobUrl.url template. The SoundCloud source found that Engine needs a
    # Windows-style path wrapped in angle brackets and ending in the real extension.
    blob_url_template: str = "<C:\\hub\\{token}.{ext}>"
    max_file_size: int = 250_000_000  # hard per-file cap (MimicDJ); file_size is a uint32
    gettrack_budget_ms: int = 4000  # Engine cancels GetTrack after about 5 s
    resolve_budget_ms: int = 1000  # resolver chain share of that budget

    @model_validator(mode="before")
    @classmethod
    def _drop_removed_keys(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        removed = sorted(REMOVED_EAAS_KEYS.intersection(data))
        if removed:
            _log.warning(
                "config [eaas] %s no longer used (the Python edge was retired); ignoring",
                ", ".join(removed),
            )
            data = {k: v for k, v in data.items() if k not in REMOVED_EAAS_KEYS}
        return data


class ResolveConfig(_Section):
    # Resolver ids in the order GetTrack asks them, and the order the background prepare
    # loop tries them. Phase 2 example: ["local", "cache", "command", "ytdlp", "ytmatch"].
    order: list[str] = Field(default_factory=lambda: ["local"])
    # Match other providers' tracks to owned files: Local files (ISRC, then artist/title/
    # duration), then the Engine DJ library's (strict: artists, title, mix and length).
    match_owned_files: bool = True
    # Phase 2: acquire Wanted tracks in the background, with retries and backoff.
    prepare_on_wanted: bool = True
    prepare_workers: int = 2
    max_attempts: int = 5
    retry_base_s: float = 300.0  # doubles per failed attempt
    audio_cache_max_bytes: int = 20 * 1024**3  # least recently used files are evicted
    # Stream on load: a track without audio but with a known length plays on its first
    # load, as a file of fixed size whose padding trickles while the audio is acquired
    # (docs/download-layer.md): an M4A with a free box for AAC sources, else a WAV with
    # a JUNK chunk. "m4a" / "wav" force one format for every track.
    stream_on_load: bool = True
    stream_format: Literal["auto", "m4a", "wav"] = "auto"
    # The M4A's leading free box (header included); its time budget is
    # free_bytes / trickle_bytes_per_s.
    free_bytes: int = Field(default=400_000, ge=16_000, le=50_000_000)
    # The M4A's announced size: the length at the source's highest bitrate times this.
    stream_margin: float = Field(default=1.06, ge=1.0, le=2.0)
    junk_bytes: int = Field(default=400_000, ge=16_000, le=50_000_000)  # the WAV's padding
    # The SC LIVE 4 gives up below 1,000 bytes/s over 10 s; 1,200 leaves a margin.
    trickle_bytes_per_s: int = Field(default=1_500, ge=1_200, le=1_000_000)
    junk_chunk: Literal["JUNK", "LIST"] = "JUNK"  # LIST: LIST/INFO/ICMT padding instead
    max_length_diff_s: float = Field(default=2.0, gt=0)  # larger: the wrong recording


class DownloadsConfig(_Section):
    """``[downloads]``: ``hub get``, whole lists fetched into the audio cache through the
    resolver chain (``hub/core/downloads.py``), shown in the Downloads folder."""

    # Tracks downloaded at once, over every list. 0: [resolve] prepare_workers.
    workers: int = Field(default=0, ge=0, le=16)
    # Reading one link (a playlist, chart, album, ...) from its provider, at most.
    list_timeout_s: float = Field(default=180.0, gt=0, le=3600)
    # Tracks taken from one link, at most.
    max_tracks: int = Field(default=2000, ge=1, le=10_000)


class DebugConfig(_Section):
    # Show the "Hub tests" folder (the stream-on-load test files of hub test-m4a) even
    # when no test file is registered; the hub writes the files at startup.
    test_tracks: bool = False


class LoggingConfig(_Section):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    json_logs: bool = True


class EdgeConfig(_Section):
    """``[edge]``: the ``hub-edge`` process (Go) that speaks EAAS to the players. ``hub run``
    starts it, supervises it and restarts it with backoff (``hub/edge_process.py``)."""

    enabled: bool = True
    # None: <repo>/edge/hub-edge[.exe], then <repo>/bin/hub-edge[.exe], then hub-edge on
    # PATH. A relative path is relative to the config file.
    binary: Path | None = None
    # hub run rebuilds the repo-local binary (<repo>/edge/hub-edge[.exe]) with go build when
    # a Go source of it (edge/ and the replaced enginedj-eaas module) is newer.
    auto_build: bool = True
    ready_timeout_s: float = Field(default=20.0, gt=0)  # wait for its HUB_EDGE_READY line
    restart_initial_s: float = Field(default=1.0, gt=0)  # first restart delay; doubles
    restart_max_s: float = Field(default=60.0, gt=0)
    stop_timeout_s: float = Field(default=5.0, gt=0)  # graceful stop, then it is killed
    log_level: Literal["debug", "info", "warn", "error"] = "info"  # HUB_EDGE_LOG_LEVEL
    # Keep what players write back (beat grids, waveforms, hot cues, loops, analysed
    # BPM/key; hub/core/performance.py) and serve it on the next load (HUB_EDGE_WRITE_BACK).
    write_back: bool = True

    @field_validator("binary", mode="before")
    @classmethod
    def _blank_is_auto(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("log_level", mode="before")
    @classmethod
    def _lower_level(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        value = value.strip().lower()
        return "warn" if value == "warning" else value  # Go's slog only knows "warn"

    @model_validator(mode="after")
    def _backoff_order(self) -> EdgeConfig:
        if self.restart_max_s < self.restart_initial_s:
            raise ValueError("restart_max_s must not be smaller than restart_initial_s")
        return self


class PartyTunnelConfig(_Section):
    """``[party.tunnel]``: the cloudflared tunnel that makes the guest page reachable from
    the guests' phones whatever the venue's firewall does (``hub/party/tunnel.py``).

    - ``quick``: a free trycloudflare.com tunnel, no account needed. Its address is new at
      every start (and after cloudflared restarts), so show the QR code of the poster
      page (``/dj/poster``, it follows the address) or print it once the hub runs.
    - ``named``: a tunnel of your Cloudflare account with a fixed hostname; the token is the
      secret ``party.tunnel_token`` and ``hostname`` the public hostname routed to the guest
      port. A printed QR code stays valid.
    - ``off``: no tunnel; the guest page is reachable only where ``guest_port`` is (with
      ``lan = true``: on the LAN).
    """

    mode: Literal["quick", "named", "off"] = "quick"
    # Both reach Cloudflare on port 7844: http2 over TCP, quic over UDP (more often blocked).
    protocol: Literal["http2", "quic", "auto"] = "http2"
    hostname: str = ""  # named: e.g. "requests.example.com" (links and QR code)
    # None: the managed tool ([tools.cloudflared]) or cloudflared on PATH. A relative path
    # is relative to the config file.
    binary: Path | None = None
    ready_timeout_s: float = Field(default=45.0, gt=0)  # starting, before it counts as down
    restart_initial_s: float = Field(default=2.0, gt=0)  # first restart delay; doubles
    restart_max_s: float = Field(default=60.0, gt=0)
    stop_timeout_s: float = Field(default=5.0, gt=0)  # graceful stop, then it is killed

    @field_validator("binary", mode="before")
    @classmethod
    def _blank_is_auto(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("hostname", mode="before")
    @classmethod
    def _bare_hostname(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        value = value.strip().lower()
        for scheme in ("https://", "http://"):
            if value.startswith(scheme):
                value = value[len(scheme) :]
        return value.rstrip("/")

    @model_validator(mode="after")
    def _backoff_order(self) -> PartyTunnelConfig:
        if self.restart_max_s < self.restart_initial_s:
            raise ValueError("restart_max_s must not be smaller than restart_initial_s")
        return self


class PartyConfig(_Section):
    """``[party]``: song requests from the dance floor (``hub/party/``, docs/party.md).

    Guests open the guest page (a QR code), give their name, search and request songs;
    the requests become the "Requests" playlist on the players, their audio is fetched
    at once, and the DJ page (loopback only) moderates. ``hub run --party`` turns it on for
    one run."""

    enabled: bool = False
    title: str = Field(default="Song requests", min_length=1, max_length=60)  # on every page
    playlist_title: str = Field(default="Requests", min_length=1, max_length=40)  # player
    # The guest page listens on 127.0.0.1:<guest_port>, the tunnel's origin; 0 = any free
    # port. The DJ page listens on 127.0.0.1:<dj_port> only and is never tunnelled.
    guest_port: int = Field(default=8770, ge=0, le=65535)
    dj_port: int = Field(default=8771, ge=0, le=65535)
    # Also serve the guest page on the LAN (server.bind_ip, or every interface), for guests
    # on the same network when there is no tunnel.
    lan: bool = False
    # Guests join with the party code carried by the QR link (?k=<code>); a new party gets
    # a new code. Off: anyone with the address can join.
    require_code: bool = True
    # The providers guests search; empty: every provider that searches.
    search_providers: list[str] = Field(default_factory=list)
    max_results: int = Field(default=30, ge=1, le=100)
    search_deadline_ms: int = Field(default=2500, ge=200, le=15_000)
    searches_per_minute: int = Field(default=30, ge=1, le=600)  # per guest
    max_open_per_guest: int = Field(default=3, ge=1, le=50)  # requests waiting to be played
    cooldown_s: int = Field(default=45, ge=0, le=3600)  # between two requests of a guest
    allow_messages: bool = True  # a dedication or note with a request
    max_message_chars: int = Field(default=80, ge=1, le=280)
    show_requesters: bool = True  # guests see who requested what
    show_messages: bool = False  # guests see each other's messages (the DJ always does)
    mark_played_on_load: bool = True  # a request loaded on a deck counts as played
    # Tracks loaded from the hub that nobody requested join the played list as the
    # DJ's picks, so guests see everything that played.
    show_dj_picks: bool = True
    hide_explicit: bool = False  # leave out tracks a provider marks explicit
    # Names and messages containing one of these (case-insensitive) are refused.
    blocked_words: list[str] = Field(default_factory=list)
    open_browser: bool = False  # open the DJ page when the hub starts
    tunnel: PartyTunnelConfig = Field(default_factory=PartyTunnelConfig)

    @field_validator("title", "playlist_title", mode="before")
    @classmethod
    def _strip(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @field_validator("search_providers", "blocked_words", mode="before")
    @classmethod
    def _clean_list(cls, value: Any) -> Any:
        if not isinstance(value, list):
            return value
        return [v.strip() for v in value if isinstance(v, str) and v.strip()]

    @model_validator(mode="after")
    def _distinct_ports(self) -> PartyConfig:
        if self.guest_port and self.guest_port == self.dj_port:
            raise ValueError("guest_port and dj_port must differ")
        return self


class HubConfig(_Section):
    server: ServerConfig = Field(default_factory=ServerConfig)
    search: SearchConfig = Field(default_factory=SearchConfig)
    browse: BrowseConfig = Field(default_factory=BrowseConfig)
    display: DisplayConfig = Field(default_factory=DisplayConfig)
    history: HistoryConfig = Field(default_factory=HistoryConfig)
    cache: CacheConfig = Field(default_factory=CacheConfig)
    eaas: EaasConfig = Field(default_factory=EaasConfig)
    resolve: ResolveConfig = Field(default_factory=ResolveConfig)
    downloads: DownloadsConfig = Field(default_factory=DownloadsConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    edge: EdgeConfig = Field(default_factory=EdgeConfig)
    debug: DebugConfig = Field(default_factory=DebugConfig)
    party: PartyConfig = Field(default_factory=PartyConfig)
    # [tools]: ffmpeg, deno and beatportdl, found or downloaded (hub/tools/manager.py).
    tools: ToolsSettings = Field(default_factory=ToolsSettings)
    providers: dict[str, dict[str, Any]] = Field(default_factory=dict)
    # [resolvers.<id>] sections, validated by each resolver's config_model.
    resolvers: dict[str, dict[str, Any]] = Field(default_factory=dict)

    @field_validator("providers", "resolvers")
    @classmethod
    def _sections_are_tables(cls, value: dict[str, Any]) -> dict[str, dict[str, Any]]:
        for name, section in value.items():
            if not isinstance(section, dict):
                raise ValueError(f"[{name}] must be a table")
        return value

    def provider_section(self, provider_id: str) -> dict[str, Any]:
        return dict(self.providers.get(provider_id, {}))

    def resolver_section(self, resolver_id: str) -> dict[str, Any]:
        return dict(self.resolvers.get(resolver_id, {}))


def load_config(path: Path | str | None = None) -> HubConfig:
    """Load the TOML config from ``path``, ``$HUB_CONFIG``, or ``./config.toml``.

    A missing file yields the defaults, so ``hub run`` works out of the box for a quick
    test with no providers configured.
    """
    if path is None:
        path = os.environ.get(CONFIG_ENV) or "config.toml"
    path = Path(path)
    if not path.exists():
        return HubConfig()
    with path.open("rb") as fh:
        data = tomllib.load(fh)
    config = HubConfig.model_validate(data)
    # Relative paths in the file are relative to the file, not to the working directory.
    if not config.server.data_dir.is_absolute():
        config.server.data_dir = (path.parent / config.server.data_dir).resolve()
    if config.edge.binary is not None:
        binary = config.edge.binary.expanduser()
        if not binary.is_absolute():
            binary = (path.parent / binary).resolve()
        config.edge.binary = binary
    config.tools.dir = _relative_to(path, config.tools.dir)
    config.party.tunnel.binary = _relative_to(path, config.party.tunnel.binary)
    for name in ("ffmpeg", "deno", "beatportdl", "cloudflared"):
        override = config.tools.tool(name)
        override.path = _relative_to(path, override.path)
    return config


def _relative_to(config_file: Path, value: Path | None) -> Path | None:
    if value is None:
        return None
    value = value.expanduser()
    return value if value.is_absolute() else (config_file.parent / value).resolve()
