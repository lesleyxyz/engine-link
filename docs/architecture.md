# Architecture

The hub is two processes on one machine. **hub-edge** (Go) speaks Engine's EAAS protocol to
the players. The **Python core** (`hub run`) does everything else: providers, search,
stable ids, caches, Wanted and the download layer. They talk over a loopback HTTP API,
the bridge. In party mode a third process, **cloudflared**, carries the guests' song
requests from the internet to the core's guest page.

```text
 SC LIVE 4 / Engine OS players                         (LAN)
   │ UDP 11224 discovery · gRPC TCP 50010 · HTTP TCP 50020 (/ping, /download)
   ▼
 hub-edge (Go, edge/)                                   one process, supervised by hub run
   enginedj-eaas server: discovery beacon, gRPC library service, HTTP file server,
   paging, event streams, Engine DJ's semantics
   backend/: library.Library over the bridge client
   │ bridge API v1: JSON over HTTP, 127.0.0.1:<random port>, bearer token
   ▼
 Python core (hub/)                                     hub run
   bridge/   BridgeServer: the bridge API on top of HubCore
   core/     HubCore: library tree, lists, search, GetTrack and media, Wanted, changes
             IdRegistry · Catalog · Cache · TrackIndex (FTS5) · SearchEngine
             ProviderRegistry · ArtworkService · SearchHistory · WantedList
   providers/  local · youtube · spotify · beatport      (hub.providers entry points)
   resolve/    ResolverChain + local · cache · beatportdl · ytdlp · ytmatch · command
               AudioCache                                       (hub.resolvers entry points)
   party/    party mode (hub run --party): PartyService (rules) · PartyStore (tables)
             GuestServer 127.0.0.1:8770 (public through the tunnel) · DjServer
             127.0.0.1:8771 (DJ token) · Tunnel (supervised cloudflared) · fit · qr
   tools/    ToolManager: ffmpeg · deno · beatportdl · cloudflared found on PATH or
             downloaded (pinned, SHA-256 verified) into <data_dir>/tools; run_hub puts
             them first on PATH
   storage/  SQLite in WAL mode (db.py, migrations/) · SecretsStore (secrets.py)
   main.py (CLI, run_hub) · edge_process.py (supervision) · logs.py · config.py

 guests' phones ──https──▶ Cloudflare ◀── cloudflared (outgoing, port 7844)
                                            │ http://127.0.0.1:<guest_port>
                                            ▼
                                          GuestServer (party/)
```

The earlier Python EAAS edge (`hub/eaas/`) and its Phase 0 tooling were retired on 2026-10-25;
they are archived in `.archive/python-eaas-edge-2026-10-25.zip` (not tracked).

`hub/providers/spotify/` is split by concern: `auth.py` (the PKCE login behind
`hub spotify-login` and the token cache in the secret `spotify.token`), `api.py` (the
official Web API through spotipy: Liked Songs and the user's playlists), `webapi.py` (the
anonymous web-player client: catalog search, public and followed playlists), `mapping.py`
(Spotify objects to tracks) and `provider.py` (the Provider, its library sync and search).

## Components

**hub-edge** (`edge/`, module `engine-link/edge`) is a thin adapter. It runs the `server`
package of enginedj-eaas (the EAAS library at [lesleyxyz/enginedj-eaas](https://github.com/lesleyxyz/enginedj-eaas),
validated against Engine DJ 5.1.0 and a real SC LIVE 4), whose
only backend is `backend.Backend`: one bridge call per player request. It keeps only the
library identity, the media sizes of the last GetTrack and thumbnails by artwork id. It
long-polls the core's change feed and turns changes into EventStream events, so players
reload the tree, or the list on screen, when late search results or Wanted updates land.
Its process contract (environment, ready line, exit codes, stop) is in
[edge/README.md](../edge/README.md) and [bridge-api.md](bridge-api.md).

**The core** (`hub/core/`) owns the rules the brief sets: Engine never waits, ids stay
stable, one failing provider never breaks the others.

- `service.py` (`HubCore`) answers every bridge call within its budget, from what is
  cached or already known. Provider calls that overrun keep going in the background and
  land in the caches for the next call; a list answered empty that way is announced
  (a content change) when it lands, so the list on screen refills.
- `registry.py` (`ProviderRegistry`) loads the providers from entry points, validates
  each `[providers.<id>]` section against the provider's `config_model`, and is the only
  way the core calls a provider: capability checks, per-provider timeouts and rate limits,
  typed errors turned into health states, a circuit breaker per provider, and caching
  with stale-while-revalidate. A provider that is down, rate limited or not running is
  served from its cache.
- `search.py` (`SearchEngine`) fans a query out to every searching provider under
  `search.deadline_ms` (or to one provider, for a prefixed query like `yt: daft punk`),
  ranks what arrived (playable first, then relevance: every query word in the artist and
  title, some, none; within that the providers take turns, each in its own ranking, in
  `search.provider_priority` order, and none places more than `search.max_per_provider`
  rows before the others'), dedupes by ISRC or artist and title within each provider
  (across providers only with `search.cross_provider_dedupe`), and lets late providers
  finish in the background, into Search History.
- `tree.py` materializes each provider's folder tree in the background and persists it,
  so GetLibrary answers at once, also right after a restart.
- `ids.py`, `catalog.py`, `cache.py`, `index.py`, `artwork.py`, `history.py`,
  `wanted.py`: stable wire ids, the last known metadata of every listed track, the
  provider call cache, the providers' full-text track indexes, thumbnails, Search History
  and Wanted.

**Providers** (`hub/providers/`) implement one small async interface over normalized
models (`providers/base.py`) and declare capabilities (search, browse, lookup, artwork).
They never touch sockets, protobuf or the database; everything comes through their
`ProviderContext`. A new source is a new package with an entry point in `hub.providers`.

**The download layer** (`hub/resolve/`) turns a track into audio: see
[download-layer.md](download-layer.md).

**Party mode** (`hub/party/`, [party.md](party.md)) runs only with `hub run --party` or
`[party] enabled`. `PartyService` holds the rules (joining, searching, requests, votes,
limits, the queue order, the DJ's actions) over its own tables (`store.py`). Two aiohttp
servers call it: the guest server, the cloudflared tunnel's origin, and the DJ server,
loopback only. The core and the party meet through two small interfaces
(`party/models.py`): `HubCore` is the party's `PartyCore` (a request goes into the
catalog with the context `hub/requests` and to the resolvers, ready at once or onto
Wanted with its acquisition queued; the BPM and key the players show; availability from
sources and Wanted), and the party is the core's `RequestsSource` (the Requests
playlist, `hub/requests`, first in the tree, its rows in queue order with the party's text
in the comment column; every load is reported to it, which marks a request played). Guest
searches go through the `ProviderRegistry`, never into Search History. Calls into the
party are bounded (1 s): a failing or slow party gives an empty Requests list, never a
failed player call.

## The bridge

[bridge-api.md](bridge-api.md) is the contract. In short:

- JSON over HTTP/1.1 on `127.0.0.1`, on a port the system picks at each start. Every
  request carries `Authorization: Bearer <token>`, a random token made at each start and
  handed to hub-edge in its environment; anything else gets 401.
- Every request carries `X-Hub-Budget-Ms`, the time hub-edge can still wait (the player's
  deadline minus a margin). The core answers within it, from cache or with partial
  results, never with a 5xx for a slow provider.
- Track ids on the wire are `"<n> <library uuid>"`; the bridge exchanges only `n`, the
  core's stable wire id. Media paths are `C:/hub/<token>.<ext>`, where the token is a
  database key that never becomes a file path.
- `GET /changes` is a long poll over the core's change feed.

## A session, end to end

1. The SC LIVE 4 broadcasts a discovery request to `255.255.255.255:11224` every 2
   seconds. hub-edge's beacon answers with the announced name (`server.display_name`), the
   source id (the library UUID) and `grpc://<address>:50010`.
2. The user picks the source: CreateTrust (granted), GetLibrary (`GET /playlists`:
   Requests in party mode, Search History, Wanted, History, then one folder per
   provider), then GetTracks for Engine's collection (`POST /list` with id `""`, served
   from `browse.collection`).
3. Opening a playlist: GetTracks, `POST /list`. hub-edge pages the list to the player.
4. Typing a search: SearchTracks, `POST /search`, answered within the search deadline.
5. Loading a track: GetTrack, `POST /track` with purpose `get_track`. With audio, the
   answer carries `media {path, size}` and the player downloads
   `/download/<C:/hub/token.ext>` from hub-edge, which streams `GET /media/<token>` from
   the core. Without, the track goes on Wanted and the player shows "Could not locate
   track".
6. The deck analyses the track and writes its beat grid, waveforms and analysed
   BPM/key back with PutEvents; every hot cue, loop or grid edit writes again.
   hub-edge's `library.Writer` forwards them (`PUT /perf`, `PUT /analysis`); the core
   keeps them per track and served audio (`core/performance.py`) and the next GetTrack
   of that audio, on any player and after restarts, carries them
   (`Library.PerformanceData`): the reload is instant, cues and loops are back.
7. Late results and Wanted changes reach the player through `/changes` and EventStream.

## Process supervision

`hub run` starts, in this order: storage, the providers (a failing one is skipped and
logged, never fatal), the resolvers, the core, the bridge, party mode when it is on
(never fatal either: a party that fails to start is torn down and the hub runs on without
it), and hub-edge last, so players never find a half-started source. Shutdown runs in
reverse. SIGINT and SIGTERM (Ctrl-C), and Ctrl-Break on Windows, stop the hub gracefully;
a second one exits at once.

Party mode starts the party service, the Requests playlist in the core, the guest server,
the DJ server, then the tunnel (`hub/party/tunnel.py`, `[party.tunnel]`): cloudflared is
`[party.tunnel] binary`, else `[tools.cloudflared]`, else cloudflared on PATH, looked up
again before every start, so a background download is picked up. It runs in its own
process group (Windows, without a console window) or session (POSIX), with the hub's
environment minus the hub's settings, its secret variables and `TUNNEL_*`; a named
tunnel's token goes in `TUNNEL_TOKEN`, never on the command line. Its output is logged
(masked); the first "Registered tunnel connection" makes it `up`, and a quick tunnel's
address is read from its output. No connection within `ready_timeout_s` (45 s): it is
killed and restarted. Restarts wait `restart_initial_s` (2 s), doubling up to
`restart_max_s` (60 s); a run up for a minute starts the backoff over. Stop: terminate,
then kill after `stop_timeout_s` (5 s).

hub-edge (`hub/edge_process.py`, `[edge]`):

- **Start**: the binary is `[edge] binary`, else `<repo>/edge/hub-edge[.exe]`, else
  `<repo>/bin/hub-edge[.exe]`, else `hub-edge` on PATH. Its environment is the process
  contract (`HUB_BRIDGE_URL`, `HUB_BRIDGE_TOKEN`, `HUB_EDGE_NAME`, `HUB_EDGE_ID`,
  `HUB_EDGE_BIND`, `HUB_EDGE_ALLOW`, `HUB_EDGE_LOG`, `HUB_EDGE_LOG_LEVEL`, ...) on top of
  the hub's own environment, minus the hub's secret variables. On Windows it runs in its
  own process group, on POSIX in its own session, so a terminal's Ctrl-C reaches only the
  hub.
- **Ready**: the hub waits `ready_timeout_s` (20 s) for its one stdout line,
  `HUB_EDGE_READY {"grpc":50010,"http":50020,"discovery":11224}`; hub-edge itself waits up
  to 15 s for the bridge's `GET /info` first.
- **Logs**: hub-edge logs JSON (or text) lines on stderr; the hub turns them into records
  of its `hub.edge` logger with their level and fields.
- **Restarts**: an edge that exits is restarted after `restart_initial_s` (1 s), doubling
  up to `restart_max_s` (60 s); a run that stayed up for a minute resets the backoff. The
  hub gives up, with an error in the log, when restarting cannot help: exit code 2 (an
  invalid environment, such as a bind address that is not an IPv4 address) or exit code 1
  several times in a row right after starting (another EAAS server holding the ports, a
  bind address this machine does not have). A Go panic is restarted.
- **Stop**: close its stdin (it stops at EOF), then Ctrl-Break (Windows) or SIGTERM
  (POSIX), then kill it after `stop_timeout_s` (5 s). If the hub dies without stopping
  it, the closed stdin pipe stops it.

`hub check-config` runs the binary once without the bridge settings: a working hub-edge
rejects that at once with exit code 2, before it opens any port.

## Data layout

Everything the hub keeps lives in `server.data_dir` (default `data` next to the config
file; `/data` in Docker):

```text
<data_dir>/
  hub.sqlite3            SQLite in WAL mode (plus -wal and -shm files while running)
  audio/                 the audio cache
    youtube/ beatport/ other/      complete files, one per distinct content, named
                                   "<Artist(s)> - <Title> (<Mix>) [<source id>].<ext>"
    .work/  .partial/              downloads and fills in progress
  test-tracks/           hub test-m4a's files (the "Hub tests" playlist)
  secrets.json           the secrets file store (when no OS keyring is used), mode 0600
  providers/<id>/        a provider's own files
  resolvers/<id>/        a resolver's own files, for example
    beatportdl/          bin/ (the private copy of beatportdl), jobs/, its token cache,
                         isrc-negative.json, text-negative.json
    ytdlp/               yt-dlp-cache/
    ytmatch/             negative.json, matches.jsonl, yt-dlp-cache/
```

The database holds the wire ids (`wire_ids`), the library UUID (`kv`), the catalog of
listed tracks, the provider call cache and persisted trees, artwork thumbnails, Search
History, Wanted, the blob tokens handed to players, the providers' track indexes (FTS5),
the audio cache's manifest and links, the acquisition jobs, and where each track's
audio came from (`track_sources`, shown in the comment column), the BPM/key of a
Beatport match (`track_metadata`), and what players wrote back (`performance`: beat
grids, waveforms, cues, loops and analysed BPM/key per track and audio, with the last
writes as received in `performance_writes`). Party mode adds its parties
(`party_sessions`, at most one current), their guests (`party_guests`, keyed by the
SHA-256 of the guest's cookie token, never the token), the requests (`party_requests`,
one per song and party, with the track as requested) and who backs each one
(`party_supporters`: requesters and upvotes), plus the DJ token in `kv`
([party.md](party.md#data)). Migrations in `hub/storage/migrations/` run at startup.

Back up the whole directory with the hub stopped. The database is what keeps ids
stable: without it every track gets a new id and the players see a new library. The
audio cache can be dropped (tracks are acquired again on demand); `secrets.json` holds
passwords.

## Stable ids

- Every track has a canonical reference `"<provider>:<key>"` and every folder or playlist
  `"<provider>/<key>"`. Keys are the providers' own stable ids: a Local root's name plus
  the file's path below it, a YouTube video id, a Spotify track URI, a Beatport track id;
  playlist keys are qualified by their owner where ids are only unique per user.
- `IdRegistry` maps each reference to an integer wire id once, in `wire_ids`
  (AUTOINCREMENT: an id is never reused, even after a delete). Ids are never derived from
  list positions or hashes, so they survive restarts, re-sorts and provider outages.
- Engine's track id is `"<n> <library uuid>"`. The library UUID is `server.library_id`
  when that is a UUID, else one generated once and kept in the database; it is also the
  source id hub-edge announces, so players recognize the library after a restart.
- The catalog keeps the last known metadata of every listed track, so GetTrack and
  Wanted answer without asking the provider, and a playlist opened before a restart opens
  with the same tracks while its provider is down.

## Resolvers and Wanted

GetTrack asks the resolvers in `[resolve] order` for audio that is already there, within
`eaas.resolve_budget_ms`. A miss puts the track on Wanted and queues it for the
background acquisition loop, which tries the resolvers in the same order, stops at the
first that makes the track playable, retries passing failures with exponential backoff
and records the outcome in the Wanted entry (`wanted`, `preparing`, `resolved`,
`failed`, with a note). Jobs are stored in the database and survive restarts.
[download-layer.md](download-layer.md) has the details.

## Security boundaries

- Players reach only hub-edge, on UDP 11224 and TCP 50010/50020. Those are
  unauthenticated by design, as in Engine DJ: `server.allow_clients` (hub-edge drops other
  clients' connections; loopback is always allowed), `server.bind_ip` and the host
  firewall keep them on the LAN.
- hub-edge accepts only `C:/hub/<token>.<ext>` download paths (anything else is 403
  without reaching the core); the core looks the token up in the database and never builds
  a file path from a request.
- The bridge listens on 127.0.0.1 only, behind a random bearer token compared in constant
  time; the token is masked in the hub's logs.
- Party mode's guest server is public while the tunnel runs: cloudflared forwards the
  internet to it on 127.0.0.1 (with `[party] lan`, the LAN reaches it directly). It serves
  only the guest page and its API and has no moderation. Guests are a random token in an
  HttpOnly cookie (the database keeps its SHA-256); writes need the `X-Party` header (and
  POSTs a JSON body) and a matching `Origin`; bodies are strict and capped at 16 KiB;
  limits apply per guest and per client address (`Cf-Connecting-IP`, believed only from
  a loopback peer); a guest can request only tracks the server returned to their own
  searches, named by opaque handles; a strict Content-Security-Policy and text-only rendering keep
  guests' names and messages from becoming markup. Nothing a guest sends reaches the
  players except through the Requests playlist.
- Party mode's DJ server listens on 127.0.0.1 only and the tunnel never points at it. It
  needs the DJ token (a cookie set by the DJ link, or a bearer token; the token is kept in
  the database, compared in constant time, printed on the console and never logged), and
  refuses non-loopback clients, requests carrying proxy headers (`Cf-Connecting-IP`,
  `Cf-Ray`, `Cf-Visitor`, `Cdn-Loop`, `X-Forwarded-For`) and any `Host` that is not a
  loopback name.
- cloudflared gets neither the hub's secrets nor its settings in its environment, only
  the named tunnel's own token.
- Secrets never live in the config (see [credentials.md](credentials.md)); log lines
  mask them, and hub-edge does not inherit them.
