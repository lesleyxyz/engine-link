# SC Live 4 Discovery Hub — Build Brief

Oct 24, 2026 · @Lesley De Keyser

## Mission and scope

Build a self-hosted Engine Remote Library source that a Denon SC Live 4 browses over the LAN, with pluggable providers behind it. Phase 1 is discovery only: search and browse. Getting audio for discovered tracks is phase 2.

**Phase 1 delivers**

- An EAAS server (UDP discovery, plaintext gRPC library service, HTTP file endpoint) that Engine treats like Engine DJ Desktop's Remote Library.
- A provider plugin system with four providers: YouTube search, the user's Spotify library without Premium, Beatport catalog search, and a Local folder provider.
- Federated search from the Live 4's search box, plus a browsable tree per provider.
- Persistent storage for stable IDs, metadata cache, artwork thumbnails, search history and a Wanted list.

**Deferred to phase 2**

- The download layer: resolving discovered tracks to playable audio.
- Mirroring unresolved tracks into TIDAL or Beatport playlists that the Live 4 streams natively.
- Performance data (beatgrids, cues) over Remote Library.

**Non-negotiable**

- Engine never waits: every RPC answers inside its deadline, from cache or partial results.
- IDs stay stable across restarts, re-sorts and provider outages.
- One failing provider never breaks browsing, search or the other providers.

Local is the only playable provider in phase 1. It exists to prove the full load path on real hardware: GetTrack, HTTP range download, playback.

## Phase 0: protocol ground truth

Before writing the core, get a known-good EAAS server working with this exact Live 4 and record the traffic. Every protocol decision is then checked against those captures, never guessed.

1. Record the Live 4's Engine OS version (Settings, About). Protocol behaviour is pinned to it; rerun Phase 0 after any firmware update.
2. Run the reference Go server (andyscuff/DenonDJ-Eaas-Server, built on go-stagelinq) against a small folder of test files. Confirm the source tile appears, a playlist opens, and a track loads and plays. Upstream only tested it on a Prime 4+, so this step also proves the Live 4 accepts third-party sources.
3. Capture on the hub's interface with tcpdump or Wireshark: UDP 11224, TCP 50010 (plaintext HTTP/2 gRPC, decoded with the .proto files) and TCP 50020 (HTTP).
4. Capture these actions separately: source discovery, opening the source, opening a playlist, a search, a track load, a failed track load, and two idle minutes.
5. If Engine DJ Desktop is available, capture a real Desktop-to-Live 4 Remote Library session too. It is the authoritative reference, including fields the community servers leave empty (BPM, key, performance data).
6. Turn captures into golden fixtures under `tests/fixtures/<engine-os-version>/`: raw discovery datagrams, decoded protobuf messages as JSON, HTTP request and response headers.
7. Write findings to `docs/protocol-notes.md`.

**Questions Phase 0 must answer**

- Discovery reply framing: string length prefixes, the protocol byte's value, unicast versus broadcast reply, how often Engine scans.
- How Engine turns `TrackBlobUrl.url` into the `/download` request (path or query), and whether it sends HEAD first.
- What Engine shows when GetTrack returns an error, and which gRPC status gives the cleanest result.
- Whether Engine re-calls GetLibrary and GetTracks on every navigation or caches them. This decides whether EventStream is needed for live updates.
- SearchTracks request shape: whole source or current playlist, filters, paging.
- Wire types of IDs (string or integer) and of the BPM and key fields.
- Which TrackMetadata fields Engine actually displays in list columns.

## EAAS protocol facts

Engine talks to a Remote Library source over three channels: UDP 11224 for discovery, plaintext gRPC on TCP 50010, and HTTP on TCP 50020. These rules come from published reverse-engineering ([EAAS source protocol notes](https://github.com/coffeegrind123/denon-prime4plus-research/blob/main/docs/10-eaas-source-protocol.md), [reference server README](https://github.com/icedream/denondj-eaas-server)); Phase 0 confirms each one on the Live 4.

**Discovery (UDP 11224)**

- Engine broadcasts a request datagram: `45 41 41 53 01 00` (ASCII `EAAS`, then `01 00`).
- The source replies `45 41 41 53 01 01`, then a 16-byte token, hostname (UTF-16BE), URL (UTF-8, `grpc://<ip>:50010`), software version (UTF-16BE), one protocol byte, and an extra string (UTF-16BE).
- Copy the exact string framing from go-stagelinq's EAAS code and verify it byte for byte against the fixtures.
- Advertise an address the Live 4 can reach. On a multi-homed host, send the reply from that same address (`IP_PKTINFO`) and bind every listener to it.
- Generate the token once and persist it, so the hub looks like the same source after restarts.

**Ports**

Use exactly 50010 for gRPC and 50020 for HTTP. A source advertising another gRPC port appeared in the picker but failed with "No connection", and Engine derives the HTTP port from the gRPC one.

**gRPC services (plaintext HTTP/2, no TLS)**

| RPC | Phase 1 behaviour |
| --- | --- |
| `networktrust.v1.NetworkTrustService/CreateTrust` | Grant immediately, optionally only for allowlisted client IPs |
| `enginelibrary.v1.EngineLibraryService/GetLibraries` | One `Library {id, title, logo}` |
| `GetLibrary` | Tree of `PlaylistMetadata`; provider folders as top-level nodes, never one single root node |
| `GetTracks` | Server-streaming; send exactly one populated response |
| `SearchTracks` | Server-streaming; exactly one populated response, built under the search deadline |
| `GetTrack` | `TrackBlob { url { url, file_size } }`, answered from known data well inside 5 s |
| `GetSearchFilters` | Mirror the captures |
| `EventStream` | Mirror the captures; keep the stream open if Engine expects that |
| `PutEvents` | Accept and store raw payloads for later analysis |
| `GetHistorySessions`, `GetHistoryPlayedTracks` | Return empty |
| `GetCredentials` | Mirror the captures |

**Data rules**

- Every string must be valid UTF-8 before protobuf marshaling: replace invalid sequences and strip control characters.
- List artwork is raw image bytes; there is no URL field. Send small JPEG thumbnails (about 200 px) to keep list responses fast.
- `file_size` is a uint32, so files stay under 4 GiB. [MimicDJ](https://github.com/MiguelDuval/MimicDJ) documents a 250,000,000-byte per-file cap; treat it as hard.
- Engine downloads the whole file before playback starts, so load time equals transfer time.
  - Potentially we can stream it while downloading in some cases (e.g. yt-dlp/beatportdl/..)

**Deadlines**

- Engine may cancel GetTrack after about 5 seconds. GetTrack answers from data already known, exact size included, and never fetches anything itself.
- Budget about 2.5 s for any RPC that fans out to providers; tune it from the captures.

**HTTP (TCP 50020)**

- Engine sends the Windows-style logical path from `TrackBlobUrl.url` back to the `/download` endpoint.
- Support HEAD, GET, `Range`, `206 Partial Content`, `Content-Length`, `Content-Range`, `Accept-Ranges` and a correct `Content-Type`.
- Make the logical path an opaque token ending in the real file extension, such as `C:\hub\<blob-token>.flac`. Look the token up in the database; never treat it as a filesystem path.

**A typical session**

1. Engine broadcasts discovery; the hub replies.
2. The user picks the source: CreateTrust, GetLibraries, GetLibrary.
3. The user opens a playlist: GetTracks.
4. The user types a search: SearchTracks.
5. The user loads a track: GetTrack, then HTTP HEAD and ranged GETs on `/download`.

**Proto files**: vendor them from MimicDJ (`app/src/main/proto/`), cross-check them against go-stagelinq's generated code, and record the source commit.

## Architecture

One Python 3.12 asyncio process holds three layers: an edge that speaks Engine's protocol, a core that owns IDs, deadlines and caching, and providers loaded as plugins.

&#91;embedded content: hub architecture · edge, core, providers\]

Requests only flow down: Engine reaches the edge, the edge hands normalized calls to the core, and the core calls providers through one interface. Nothing below the edge imports protobuf.

**Stack**

- Python 3.12+ on asyncio, with `grpcio` (`grpc.aio`) and protobuf code generated from the vendored `.proto` files.
- `aiohttp` for HTTP on 50020 (HEAD, Range, 206).
- SQLite in WAL mode through `aiosqlite`, with FTS5 for local search.
- `httpx` for provider calls, `mutagen` for tags, Pillow for thumbnails, pydantic for models and config, uv for packaging.
- Why Python: the provider ecosystem (ytmusicapi, yt-dlp, the beets-beatport4 auth reference) is Python, and the EAAS surface is about a dozen RPCs. Keep the Go reference server for Phase 0 and for regression comparisons.

**Layering rules**

- Only `eaas/` imports protobuf or knows Engine quirks. `eaas/wire.py` is the single mapper between normalized models and wire messages.
- `core/` works on normalized models only.
- Providers never see Engine types, sockets or the database.

**Repository layout**

```text
hub/
  eaas/        discovery.py  grpc_server.py  http_server.py  wire.py  proto/
  core/        models.py  ids.py  registry.py  tree.py  search.py  cache.py  artwork.py  wanted.py
  providers/   base.py  local/  youtube/  spotify_export/  beatport/
  resolve/     base.py  local.py
  storage/     db.py  migrations/
  config.py  main.py
tests/
  fixtures/<engine-os-version>/  probe/  test_discovery.py  test_wire_golden.py  test_http_range.py
docs/
  protocol-notes.md
```

## Provider plugin contract

Every source is a plugin implementing one small async interface over normalized models. The core never branches on provider names, so a new source means a new package, not core edits.

**Capabilities**: a provider declares what it can do, and the core only calls what is declared.

- `SEARCH`: free-text track search.
- `BROWSE`: a tree of folders and playlists.
- `LOOKUP`: refresh one track's metadata by key.
- `ARTWORK`: fetch cover images.
- `RESOLVE` (phase 2): return playable audio.
- `MIRROR` (phase 2): write playlists to a streaming service.

**Interface**

```python
class Provider(Protocol):
    id: str                      # stable slug: "local", "youtube", "spotify", "beatport"
    title: str                   # folder name shown on the Live 4
    capabilities: frozenset[Capability]

    async def start(self, ctx: ProviderContext) -> None: ...
    async def stop(self) -> None: ...
    async def health(self) -> ProviderHealth: ...                        # ok | degraded | down, plus reason

    async def search(self, q: SearchQuery) -> SearchPage: ...            # SEARCH
    async def browse_roots(self) -> list[Node]: ...                      # BROWSE
    async def browse(self, node_key: str, page: PageRequest) -> NodePage: ...  # BROWSE
    async def lookup(self, track_key: str) -> Track | None: ...          # LOOKUP
    async def artwork(self, ref: ArtworkRef) -> bytes | None: ...        # ARTWORK
```

`ProviderContext` gives each provider a shared HTTP client with its own rate limiter, a namespaced cache, its config section, a secrets store, a logger and a clock. Providers never touch protobuf, sockets or the database directly.

**Normalized models**

```python
class Track(BaseModel):
    provider: str
    key: str                         # provider-native id: YouTube video id, Beatport track id, Spotify URI
    title: str
    artists: list[str]
    mix: str | None = None           # "Extended Mix", "Edit", "VIP"
    album: str | None = None
    label: str | None = None
    genre: str | None = None
    bpm: float | None = None
    key_camelot: str | None = None   # "8A"
    key_text: str | None = None      # "A min"
    duration_ms: int | None = None
    release_date: date | None = None
    isrc: str | None = None
    artwork: ArtworkRef | None = None
    web_url: str | None = None
    playable: bool = False           # phase 1: True only for Local
    extras: dict[str, Any] = {}

class Node(BaseModel):               # a folder or playlist in Engine's tree
    provider: str
    key: str                         # provider-scoped, owner-qualified when needed
    title: str
    kind: Literal["folder", "playlist", "search"]
    track_count: int | None = None
    has_children: bool = False
```

**Stable IDs**

- A track's canonical reference is `"{provider}:{key}"`; a node's is `"{provider}/{key}"`.
- `core/ids.py` keeps a SQLite table mapping canonical references to wire IDs, in whatever type the proto field needs (integer or string).
- Wire IDs are allocated once and never reused. Never derive them from list positions or from hashes that could collide.
- Qualify node keys with the owner whenever a provider's own IDs are only unique per user, for example `<owner>/<playlist-slug>`.

**Errors**

- Providers raise typed errors: `AuthExpired`, `RateLimited(retry_after)`, `ProviderUnavailable`, `NotFound`.
- The core turns them into partial results, updates provider health, and keeps serving cached data. Stack traces never reach Engine.

**Caching**

- The core caches provider calls by `(provider, operation, normalized arguments)`, with a TTL per operation and stale-while-revalidate.
- Starting TTLs: search 24 h, charts 6 h, library 1 h, artwork 30 days. Tune them later.

**Registration**: a provider is a package exposing an entry point in the `hub.providers` group, plus a config section. A disabled or crashing provider is skipped at startup and reported in the logs.

## Phase 1 providers

Four providers ship in phase 1. YouTube, Spotify and Beatport are discovery-only; Local is playable, so the full Engine load path gets proven on hardware.

| Provider | Backend | Auth | Search | Browse roots | Playable |
| --- | --- | --- | --- | --- | --- |
| Local | Filesystem plus mutagen tags | None | Local FTS5 index | Folders, All tracks | Yes |
| YouTube | ytmusicapi (songs), yt-dlp flat extraction (videos) | None | Live, cached | Search history, configured playlists | No |
| Spotify | Account data export (JSON) | None; no Premium needed | Local FTS5 index | Liked Songs, your playlists | No |
| Beatport | API v4 with the user's own token | Beatport login | Live, cached | Genres, Top 100 per genre, charts | No |

### Local (reference provider)

- Scan configured folders for formats Engine plays (MP3, M4A/AAC, FLAC, WAV, AIFF, OGG) and read tags with mutagen, including ISRC, BPM and key when present.
- Index into SQLite FTS5. Folders become nodes, plus an All tracks playlist.
- GetTrack returns the exact file size; HTTP serves the file with ranges. Pick up folder changes with a watcher or periodic rescan.
- Its matcher becomes the first phase-2 resolver: owned files by ISRC, then by artist, title and duration.

### YouTube

- Primary backend: [ytmusicapi](https://ytmusicapi.readthedocs.io/en/stable/), unauthenticated, `YTMusic().search(query, filter="songs")`. It returns separate title, artists, album, duration and video ID, which later matching needs.
- Secondary backend: [yt-dlp](https://github.com/yt-dlp/yt-dlp) as a library with flat extraction, on `ytsearch{N}:{query}` and on playlist URLs. It covers DJ edits, bootlegs and sets that exist only as plain videos. Set `extract_flat` and `skip_download`, and never request formats.
- Parse plain video titles into artist, title and mix, such as `Artist - Title (Extended Mix)`. Treat a channel named `<Artist> - Topic` as the artist.
- Both unofficial backends break when YouTube changes things. Pin versions, update often, and install the JavaScript runtime yt-dlp now recommends for YouTube ([announcement](https://github.com/yt-dlp/yt-dlp/issues/15012)).
- Both libraries are synchronous: run them in a thread pool with hard timeouts.

### Spotify

- Allow for either using SpotAPI unauthenticated or authenticated (premium)&#32;

### Beatport

- API v4 has no self-serve access. [beets-beatport4](https://pypi.org/project/beets-beatport4/) authenticates with the user's own account through the authorization-code grant, using the client ID that Beatport's [API docs page](https://api.beatport.com/v4/docs/) uses. Port that flow; read its source for the exact steps.
- Fallback auth: the user logs in on the docs page and pastes the JSON returned by `https://api.beatport.com/v4/auth/o/token/`.
- Keep tokens in the secrets store and refresh before expiry. On auth failure, mark the provider degraded and keep serving cache.
- Treat the docs page's Swagger UI as the contract: catalog search, tracks with BPM, key and genre filters, track by ID, genres, charts, releases. All need the bearer token.
- Map name, mix name, artists, remixers, BPM, key (to Camelot), genre and sub-genre, label, release, release date, ISRC, length and image.
- Beatport serves dynamically resized images, so request about 200 px thumbnails rather than resizing originals.
- Rate-limit politely, starting at 2 requests per second, and cache charts and genre lists.

## How discovery appears on the Live 4

Each provider is a top-level folder, because Engine renders GetLibrary's top level directly. Search fans out to all providers under one hard deadline and returns exactly one response.

**Library tree**

- Search History
  - one playlist per recent query, newest first, holding merged results (keep the last 50)
- Wanted
  - tracks the user tried to load that have no audio yet; phase 2's work queue
- Local
  - one folder per scanned directory, plus All tracks
- YouTube
  - Searches (one playlist per query), plus playlists listed in config
- Spotify
  - Liked Songs, then each playlist from the export
- Beatport
  - Genres, each with its Top 100, then Charts

If Phase 0 shows GetTracks has no paging, cap lists at 500 tracks and split bigger playlists into numbered parts.

**Search fan-out**

1. Normalize the query (case, whitespace, accents) and check the cache. A hit answers immediately.
2. Call every SEARCH-capable provider concurrently, each with its own timeout inside the overall deadline (start at 2.5 s).
3. At the deadline, merge what arrived: playable tracks first, then provider priority from config, then match score.
4. Dedupe by ISRC, else by normalized artist and title with durations within 2 s.
5. Send exactly one SearchTracks response.
6. Let late providers finish in the background. Their results land in that query's Search History playlist and in the cache.
7. If Phase 0 shows EventStream can announce library changes, push one when late results land. Otherwise they appear on the next open.

**Showing where a result came from**: prefix each discovery result with a short provider tag such as `[YT]`, `[BP]` or `[SP]`. Put it in whichever field Engine shows most prominently (a Phase 0 finding) and make the format configurable.

**Unplayable tracks (phase 1)**

- They list normally; the provider tag already signals they can't load yet.
- When Engine calls GetTrack on one, add it to Wanted with a timestamp and the query or playlist it came from. Then fail fast with whichever gRPC status Phase 0 shows gives the cleanest on-device message.
- Never let GetTrack hang until Engine's own timeout.

**Metadata on screen**: fill BPM, key and duration whenever a provider has them (Beatport has all three), so the user can sort and filter on the Live 4 before acquiring anything. Artwork comes from provider thumbnails, resized once and cached.

## Download layer seam (phase 2)

Phase 2 adds audio without touching the Engine-facing edge: GetTrack asks a resolver chain for an `AudioSource`, and the HTTP server only ever streams `AudioSource`s. Build these interfaces now and ship one implementation.

```python
class AudioSource(Protocol):
    size: int                    # exact byte count, known before GetTrack returns
    ext: Literal["mp3", "m4a", "flac", "wav", "aiff", "ogg"]
    mime: str
    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]: ...

class Resolver(Protocol):
    id: str
    async def resolve(self, track: Track) -> AudioSource | None: ...  # fast: already-known sources only
    async def prepare(self, track: Track) -> None: ...                # background job: acquire, verify, cache
```

- GetTrack calls `resolve()` on each resolver in config order, within about 1 s in total. A hit registers a blob token and returns `TrackBlob { url, file_size }`; a miss adds the track to Wanted and fails fast.
- We will implement yt-dlp, beatportdl and more providers soon. Make sure to take this into accoutn.
- Phase 1 ships `LocalResolver` only, serving Local tracks. Matching other providers' tracks to owned files (ISRC, then artist, title and duration) can land early, since it needs no downloads.
- `prepare()` jobs run in a worker queue, never inside an RPC. Wanted feeds that queue.
- Audio cache: content-addressed files under `data/audio/`, plus a manifest table (track reference, file, size, sha256, source, acquired time). Never expose a partial file whose final size is unknown: `file_size` must be exact.
- Progressive serving is fine when the final size is known in advance. GetTrack returns that size, and the HTTP handler waits on the cache fill, as the EAAS notes recommend for slow sources.
- Mirror hook (`MIRROR` capability): push unresolved tracks into a streaming playlist the Live 4 plays natively. TIDAL's official API ([developer.tidal.com](https://developer.tidal.com)) supports ISRC lookups and playlist writes, and [TIDAL on Denon hardware shows personal playlists](https://listen.tidal.com/partners/denondj). [Playlists saved on Beatport appear under My Playlists](https://www.beatportal.com/articles/2133-how-to-access-beatport-streaming-directly-from-engine-dj-hardware) in Engine's Beatport source.

## Configuration, deployment and networking

The hub sits on the Live 4's subnet, binds the fixed ports on one LAN address, and keeps secrets out of config files.

**Config file (TOML)**

```toml
[server]
bind_ip = "192.168.1.50"         # advertised in discovery; every listener binds here
display_name = "Hub"             # name on the Live 4's source picker
allow_clients = ["192.168.1.0/24"]
# gRPC 50010 and HTTP 50020 are fixed, not configurable

[search]
deadline_ms = 2500
max_results = 60
provider_priority = ["local", "beatport", "spotify", "youtube"]

[providers.local]
paths = ["/srv/music"]

[providers.youtube]
backends = ["ytmusic", "ytdlp"]   # add "dataapi" when YOUTUBE_API_KEY is set
playlists = []

[providers.spotify]
export_dir = "/var/lib/hub/spotify-export"

[providers.beatport]
auth = "password"                 # or "pasted-token"
# BEATPORT_USERNAME and BEATPORT_PASSWORD come from the environment or the OS keyring
```

**Networking**

- Same layer-2 subnet as the Live 4. Discovery is a UDP broadcast, so no guest Wi-Fi and no client isolation.
- In Docker, use host networking: [the broadcast never reaches a container on the default bridge network](https://community.enginedj.com/t/self-hosted-music-library/68685/11).
- The Live 4 has no Ethernet jack, but [owners use a USB-Ethernet dongle because Remote Library downloads over Wi-Fi were slow](https://community.enginedj.com/t/usb-ethernet-works-on-sc-live-4/49150). Prefer wired at gigs.
- [MimicDJ notes](https://github.com/MiguelDuval/MimicDJ) that Engine OS doesn't support WPA3-only networks.
- For gigs, a small travel router gives the hub and the Live 4 their own private network.
- Firewall: allow UDP 11224 and TCP 50010 and 50020 from the LAN only.

**Running it**

- Hosts: Raspberry Pi 4 or 5 on a 64-bit OS, a mini PC, a NAS or a laptop.
- One process using Docker, JSON logs.
- Package with uv and pin every dependency; keep yt-dlp and ytmusicapi on a fast update path.
- Start in this order: storage, providers (failures logged, never fatal), HTTP, gRPC, and discovery last, so Engine never finds a half-started source.

## Testing and acceptance

Phase 1 is done when the Live 4 browses and searches all four providers within the deadlines, plays Local tracks, and the hub's wire output matches the Phase 0 fixtures.

**Test layers**

- Unit: models, ID registry stability, title parsing, Beatport key to Camelot mapping, the UTF-8 sanitizer, the discovery packet encoder.
- Golden wire tests: build each response and compare it with the Phase 0 fixtures (fields present, types, ordering where it matters).
- Probe client (`tests/probe/`): a fake Engine that sends discovery, calls CreateTrust, GetLibraries, GetLibrary, GetTracks, SearchTracks and GetTrack, then sends HEAD and ranged GETs to `/download` and checks 206 and the range headers. Run it against the hub and against the reference Go server.
- Provider contract tests replay recorded HTTP responses. Live tests sit behind a flag, so CI never depends on YouTube or Beatport being up.
- Failure drills: provider timeout, expired Beatport token, no internet, corrupt Spotify export. Browsing keeps working from cache in every case.
- Load: 20 back-to-back searches and fast scrolling through a 500-track playlist with no missed deadlines.

**Hardware acceptance on the Live 4**

- [ ] The hub appears as a source within one discovery cycle and survives restarts of both the hub and the Live 4.
- [ ] The tree renders all six top-level folders, with artwork.
- [ ] GetLibrary and GetTracks answer from cache in under 500 ms.
- [ ] A search returns merged results within the deadline, even with one provider forced to time out.
- [ ] A Local track loads and plays; HTTP passes HEAD, full GET and ranged GET tests.
- [ ] Loading a discovery-only track fails cleanly and adds it to Wanted.
- [ ] After a hub restart, a playlist opened before the restart still opens with the same tracks.
- [ ] Disabling any one provider changes nothing for the others.
- [ ] Fixtures and protocol notes are recorded for the Live 4's Engine OS version.

## Provider Considerations

Discovery reads metadata only.&#32;

**Security**

- gRPC and HTTP are unauthenticated by design. Bind them to the LAN address, enforce `allow_clients`, and never port-forward them.
- Treat the logical path Engine sends to `/download` as untrusted input. Look the token up in the database, reject anything else, and never build a filesystem path from it.

**Provider etiquette**

- Per-provider rate limits and exponential backoff; honour `Retry-After`.
- The unofficial backends (ytmusicapi, yt-dlp, the Beatport token flow) can break any day. Each sits behind a feature flag, reports its health, and fails without taking down the rest.

## References

Read the first five before writing any protocol code; this brief summarizes them, and they win wherever they disagree with it.

| Source | Use it for |
| --- | --- |
| [EAAS source protocol notes](https://github.com/coffeegrind123/denon-prime4plus-research/blob/main/docs/10-eaas-source-protocol.md) | Discovery bytes, RPC list, deadlines, HTTP contract, external testing steps |
| [DenonDJ-Eaas-Server](https://github.com/andyscuff/DenonDJ-Eaas-Server) ([maintained fork](https://github.com/icedream/denondj-eaas-server)) | Phase 0 baseline server, port layout, Navidrome integration example |
| [go-stagelinq](https://github.com/icedream/go-stagelinq) | Discovery packet framing and generated protobuf code to diff against |
| [MimicDJ](https://github.com/MiguelDuval/MimicDJ) | `.proto` files, wire protocol notes, per-file size cap |
| [chrisle/StageLinq](https://github.com/chrisle/StageLinq) | A second EAAS implementation (TypeScript) for cross-checking |
| [SoundCloud EaaS source](https://github.com/coffeegrind123/denon-prime4plus-soundcloud-eaas) | A working third-party source, including the slow-media pattern |
| [Spotify February 2026 migration guide](https://developer.spotify.com/documentation/web-api/tutorials/february-2026-migration-guide) | Why the Web API needs Premium; `/items` endpoint changes for a future backend |
| [Spotify: Understanding your data](https://support.spotify.com/us/article/understanding-your-data/) | What the account data export contains |
| [beets-beatport4](https://pypi.org/project/beets-beatport4/) ([source](https://github.com/Samik081/beets-beatport4)) | Beatport v4 authorization flow, image resizing, genre handling |
| [Beatport API v4 docs](https://api.beatport.com/v4/docs/) | Endpoint contract (Swagger UI) |
| [ytmusicapi docs](https://ytmusicapi.readthedocs.io/en/stable/) | Song search and playlist reads |
| [yt-dlp JavaScript runtime announcement](https://github.com/yt-dlp/yt-dlp/issues/15012) | Runtime requirements for YouTube support |
| [YouTube Data API quota in 2026](https://www.getphyllo.com/post/is-the-youtube-api-free-in-2026-quota-limits-costs-when-to-pay) | Quota math for the optional official backend |
| [Engine DJ 3.0 FAQ](https://support.enginedj.com/support/solutions/articles/69000833835-engine-dj-3-0-frequently-asked-questions) | How the official Remote Library is meant to behave |
