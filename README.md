# SC Live 4 Discovery Hub

A self-hosted Engine Remote Library source for the Denon SC LIVE 4 and other Engine OS
players. It shows up in the player's source list the way a computer running Engine DJ
does, and serves one library assembled from several providers: your own music folders,
YouTube and YouTube Music, Spotify (catalog search, plus your Liked Songs and playlists
once you log in) and the Beatport catalog. You browse and search them on the player. A track that has no audio
yet goes on a Wanted list when you try to load it, is acquired in the background
(beatportdl with your Beatport streaming plan, yt-dlp, YouTube matching) and plays on a
later load.

What it holds to:

- **The player never waits.** Every request is answered within its deadline, from cache
  or with partial results. A search goes to every provider at once and answers within
  2.5 s; providers that are late add their results to Search History.
- **Ids are stable.** Tracks and playlists keep their ids across restarts, re-sorts and
  provider outages, so a playlist opened yesterday opens with the same tracks today.
- **One failing provider never breaks the others.** A provider that is down, slow or
  misconfigured is skipped and its cached results are served.

Status: the player-facing protocol comes from enginedj-eaas (see
[Protocol reference](#protocol-reference)), which was validated against Engine DJ 5.1.0
and a real SC LIVE 4 on Engine OS 5.0.4. The hub's hardware acceptance list is in
`SC Live 4 Discovery Hub — Build Brief.md`. Eager downloads stay off until they are
verified on the player.

## How it works

```text
SC LIVE 4 / Engine OS players
   │  UDP 11224 discovery · TCP 50010 gRPC · TCP 50020 HTTP (/ping, track downloads)
   ▼
hub-edge   Go, edge/: the enginedj-eaas server
   │  bridge API: JSON over HTTP on 127.0.0.1, random port, bearer token
   ▼
Python core   hub run
   ├─ providers ........ Local · Engine DJ · YouTube · Spotify · Beatport
   ├─ core ............. federated search · stable ids · caches · Search History · Wanted · History
   ├─ download layer ... local · cache · beatportdl · ytdlp · ytmatch · command
   ├─ party mode ....... guest page · DJ page · cloudflared tunnel   (hub run --party)
   └─ storage .......... SQLite (WAL) · audio cache · secrets
```

hub-edge speaks Engine's EAAS protocol (discovery, the gRPC library service, the HTTP file
server) and answers every player request by asking the core over the bridge
([docs/bridge-api.md](docs/bridge-api.md)). `hub run` starts the core and the bridge,
then starts hub-edge and supervises it. On the player the library looks like this:

- **Requests** (party mode only): the songs guests requested from their phones, ordered
  by votes ([Party mode](#party-mode))
- **Search History**: one playlist per recent search (the last 50), newest first. A search
  is added once you stop typing for 1.5 s or load or open one of its results
- **Wanted**: tracks you tried to load that have no audio yet
- **History**: the tracks loaded onto the decks, one folder per month (`2026-10 October`)
  with one playlist per day (`2026-10-25 Sun`), newest first, each in load order. A day
  starts at 06:00, so a gig past midnight stays one playlist; a quick reload of the same
  track is listed once (`[history]` in `config.example.toml`)
- **Downloads**: one playlist per list you fetched with `hub get` (a Beatport chart, a
  Spotify album, a YouTube playlist, ...), newest first, each with all of the list's
  tracks in source order; they fill in as their audio arrives. Shown once there is one
- **Local**: All tracks, then one folder per music folder
- **Engine DJ**: All tracks, then your Engine DJ playlists and folders in Engine's order
- **YouTube**: Searches (one playlist per search), then the playlists you configured
- **Spotify**: Liked Songs, then your playlists (after `hub spotify-login`)
- **Beatport**: My Playlists (your own, while logged in), Top 100, Genres (each with its
  Top 100), Charts

Discovered tracks carry a provider tag in the comment column, `[YT]`, `[SP]` or `[BP]`,
followed by where their audio comes from once it is there: `[SP] ← YT` (a Spotify track
downloaded through its YouTube match), `[SP] ← BP` (through its Beatport match), `[BP] ← BP`,
`[BP] ← local` (your own file of the same recording), `[BP] ← EN` (a file of your Engine
DJ library). Local tracks carry none, Engine DJ library tracks `[EN]`
(`[display]` in `config.example.toml`). More in [docs/architecture.md](docs/architecture.md).

## Requirements

- **Python 3.12** and [uv](https://docs.astral.sh/uv/).
- **Go 1.26** to build hub-edge. An older go (1.21 or newer) from go.dev downloads 1.26
  by itself; distribution packages may turn that off (Debian sets `GOTOOLCHAIN=local`), so
  install Go from <https://go.dev/dl/> or build with `GOTOOLCHAIN=auto`.
- **enginedj-eaas** ([lesleyxyz/enginedj-eaas](https://github.com/lesleyxyz/enginedj-eaas)) needs nothing from you: `go`
  downloads it, pinned to a commit in `edge/go.mod`. To build against a local checkout
  (e.g. while changing it), run `go mod edit -replace enginedj-eaas=../../rea-enginedj-eaas`
  in `edge/`.
- **For YouTube downloads**: a JavaScript runtime for yt-dlp's YouTube challenge solver,
  Deno 2.3+ or Node.js 22+ (Debian 13 and Raspberry Pi OS package older Node.js
  versions), and **ffmpeg**, which transcodes when YouTube has no AAC stream. The hub
  downloads both by itself when they are missing ([External tools](#external-tools)).
- **Optional**: [beatportdl](https://github.com/unspok3n/beatportdl), for Beatport
  downloads with your own Beatport streaming plan ([docs/beatportdl.md](docs/beatportdl.md));
  also downloaded by the hub when `beatportdl` is in `[resolve] order`.
- A Windows or Linux machine on the same network segment as the player: a laptop, a mini
  PC, a NAS, or a Raspberry Pi 4/5 with a 64-bit OS. Docker on Linux works too.

## Quick start

### Windows

Install the tools once, then open a new terminal so they are on PATH:

```powershell
winget install --id astral-sh.uv
winget install --id GoLang.Go
# Optional: the hub downloads ffmpeg and Deno itself when they are missing.
winget install --id Gyan.FFmpeg
winget install --id DenoLand.Deno
```

Build, install and configure:

```powershell
cd engine-link
pwsh scripts\build-edge.ps1              # builds edge\hub-edge.exe
uv sync                                  # creates .venv with the hub and its dependencies
Copy-Item config.example.toml config.toml
notepad config.toml                      # see "Configure" below
uv run hub secrets set beatport.username # optional: Beatport (prompts, not echoed)
uv run hub secrets set beatport.password
uv run hub check-config
uv run hub run
```

After the first build, `hub run` rebuilds `edge\hub-edge.exe` by itself whenever its Go
sources (or a local enginedj-eaas checkout that `edge/go.mod` points at) are newer, as long as Go is on
PATH (`[edge] auto_build`, on by default; `hub check-config` says when it is stale).

In Windows PowerShell 5.1, run the build script as
`powershell -ExecutionPolicy Bypass -File scripts\build-edge.ps1`. Allow the hub's ports
from your LAN (in an Administrator PowerShell), and make sure Windows treats the network
as Private:

```powershell
New-NetFirewallRule -DisplayName "Discovery Hub (EAAS UDP)" -Direction Inbound -Profile Private `
  -RemoteAddress LocalSubnet -Protocol UDP -LocalPort 11224 -Action Allow
New-NetFirewallRule -DisplayName "Discovery Hub (EAAS TCP)" -Direction Inbound -Profile Private `
  -RemoteAddress LocalSubnet -Protocol TCP -LocalPort 50010,50020 -Action Allow
```

### Linux and Raspberry Pi

```sh
sudo apt install curl unzip git                     # and ffmpeg, to use the system's
curl -LsSf https://astral.sh/uv/install.sh | sh     # uv
# Go 1.26 from https://go.dev/dl/ (linux-arm64 on a Raspberry Pi 4/5).
cd engine-link
bash scripts/build-edge.sh                           # builds edge/hub-edge
uv sync
cp config.example.toml config.toml
nano config.toml                                     # see "Configure" below
uv run hub secrets set beatport.username             # optional: Beatport
uv run hub secrets set beatport.password
uv run hub check-config
uv run hub run
```

With Go installed, `hub run` rebuilds `edge/hub-edge` when its sources changed (after a
`git pull`, say), like on Windows. No Go on the Pi? Cross-compile on another machine with
`bash scripts/build-edge.sh --os linux --arch arm64` (or
`scripts\build-edge.ps1 -Os linux -Arch arm64`), copy the result to the Pi as
`engine-link/bin/hub-edge` and `chmod +x` it there. ffmpeg, Deno and beatportdl are
downloaded into `data/tools` on the first `hub run` when they are not on PATH
([External tools](#external-tools)). On a machine without a desktop session there is no OS
keyring, and secrets go to `data/secrets.json` (mode 0600). Open the ports for your LAN
only, for example with ufw:

```sh
sudo ufw allow from 192.168.1.0/24 to any port 11224 proto udp
sudo ufw allow from 192.168.1.0/24 to any port 50010,50020 proto tcp
```

### Configure

`config.example.toml` documents every option. The ones to look at first:

- `[server] display_name`: the name in the player's source list.
- `[server] allow_clients`: your LAN, e.g. `["192.168.1.0/24"]`. Empty lets everyone in.
- `[server] bind_ip`: this machine's LAN address, when it has several network interfaces.
- `[[providers.local.paths]]`: your music folders, each with a fixed `name` (it is part of
  every track id below it).
- `[providers.spotify] client_id`: your Spotify app's Client ID, for your own library
  ([Spotify](#spotify)). Catalog search works without it.
- `[resolve] order`: the download layer. The example enables all of it; `["local"]`
  downloads nothing.

Secrets never go in the config: see [Credentials](#credentials). Then run
`hub check-config` and fix what it reports. It validates every section against its
provider or resolver, checks that `bind_ip` belongs to this machine and that the
hub-edge binary is found and runs, and exits with 1 on errors.

### On the player

Start `hub run`, then pick the source named after `display_name` in the player's source
list; it appears within a few seconds (the SC LIVE 4 looks for sources every 2 seconds).
Search with the player's search box; open Search History later to see what late
providers added. Results that match every word of the search come first, with the
providers taking turns. Start a search with `yt:`, `bp:`, `sp:` or `local:` (or
`youtube:`, `beatport:`, `spotify:`) to search that source only, as in `yt: high note`.

### Running as a service (Linux)

```ini
# /etc/systemd/system/engine-link-hub.service
[Unit]
Description=SC Live 4 Discovery Hub
Wants=network-online.target
After=network-online.target

[Service]
# Adjust the user and the paths to your installation.
User=pi
WorkingDirectory=/home/pi/engine-link
# No OS keyring for a service: secrets.json or the environment. The hub puts the tools
# it manages (data/tools) first on PATH itself.
Environment=PATH=/usr/local/bin:/usr/bin:/bin
Environment=HUB_SECRETS_KEYRING=0
# Optional secrets as BEATPORT_USERNAME=... lines; chmod 600 the file.
EnvironmentFile=-/etc/engine-link-hub.env
ExecStart=/home/pi/engine-link/.venv/bin/hub run --config /home/pi/engine-link/config.toml
# SIGTERM to the hub only: it stops hub-edge itself, in order.
KillMode=mixed
Restart=on-failure
RestartSec=5
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

`sudo systemctl daemon-reload && sudo systemctl enable --now engine-link-hub`, then
`journalctl -u engine-link-hub -f` for the log.

## Commands

`hub` is installed in the virtual environment: `uv run hub ...` from the repository, or
`.venv/bin/hub` (`.venv\Scripts\hub.exe` on Windows); `python -m hub` works too. Every
command takes `--config PATH`; the default is `$HUB_CONFIG`, else `./config.toml`.

| Command | What it does |
| --- | --- |
| `hub run [--party]` | Runs the hub: storage, providers, resolvers, the core, the bridge, party mode (with `--party` or `[party] enabled`), then hub-edge. `hub` alone does the same. Ctrl-C (SIGINT, SIGTERM, Ctrl-Break) stops it cleanly; a second one exits at once. |
| `hub check-config` | Validates the config, every `[providers.*]` and `[resolvers.*]` section, the server addresses and the hub-edge binary. Exit code 1 on errors. |
| `hub secrets list` | The secrets the hub uses and where each is set (`env`, `keyring`, `file`); never values. |
| `hub secrets set NAME [--value-stdin]` | Stores a secret: prompts without echo, or reads standard input. |
| `hub secrets get NAME [--show]` | Where a secret is set; the value only with `--show`. |
| `hub secrets delete NAME` | Removes it from the keyring and the file. |
| `hub beatport-login [--username U] [--password-stdin \| --paste-token]` | Logs in to Beatport and stores the API token. |
| `hub spotify-login [--no-browser] [--paste-url URL] [--client-id ID]` | Logs in to your Spotify account (your own developer app, PKCE) and stores the token. `--no-browser` prints the URL and asks for the address the browser ends on. |
| `hub spotify-logout` | Removes the stored Spotify login. |
| `hub tools status` | Where ffmpeg, Deno, beatportdl and cloudflared come from (configured, system, managed, missing). |
| `hub tools install [NAME ...] [--force]`, `hub tools update [NAME ...]` | Downloads the tools (pinned, SHA-256 verified), or moves managed ones to the pinned version. Exit code 1 when one failed. |
| `hub wanted [--limit N]` | The Wanted list with status, request count, notes and where each track was loaded from. |
| `hub get URL [URL ...] [--name NAME] [--dry-run]` | Downloads whole lists into the audio cache through the download layer: Beatport charts, releases, tracks and playlists (yours, or public ones), Spotify playlists, albums and tracks, YouTube playlists and videos. Each link becomes a playlist in the Downloads folder (with `--name`, all of them go into the list of that name, added to when it exists). One line per track, then a summary: downloaded, already had, failed with the reason; failed tracks go on Wanted. `--dry-run` lists what would be fetched. With `hub run` running, the hub does the work and the player sees the tracks arrive; otherwise the core runs in this command. Exit code 1 when a link could not be read or a track failed. |
| `hub get --list`, `hub get --remove NAME` | The lists and where they stand; removes a list (by name, id or link) from Downloads. Downloaded files stay. |

`--no-keyring` (or `HUB_SECRETS_KEYRING=0`) keeps secrets in `<data_dir>/secrets.json`
only.

## Credentials

Secrets come from, in this order: environment variables (`beatport.password` is
`BEATPORT_PASSWORD`: upper case, dots become underscores), the OS keyring (service
`engine-link-hub`, the secret's name as the user), then `<data_dir>/secrets.json`.
`hub secrets set NAME` stores into the keyring when there is one, else into the file.

| Secret | Needed for |
| --- | --- |
| `beatport.username`, `beatport.password` | The Beatport provider (password login) and beatportdl downloads |
| `spotify.client_id` | Your Spotify app's Client ID, unless it is in `[providers.spotify] client_id` |
| `spotify.sp_dc` | Only `[providers.spotify] web = "cookie"` |
| `party.tunnel_token` | Only party mode with a named tunnel (`[party.tunnel] mode = "named"`) |

The hub manages `beatport.token` and `spotify.token` itself (`hub beatport-login`,
`hub spotify-login` and every refresh write them): never set them. `hub secrets list` shows
them apart from the names you set. `spotify.totp_secret` is needed only when the log asks
for a newer Spotify web player secret.

Local, YouTube and Spotify's anonymous catalog search need nothing. Do
not set `BEATPORT_TOKEN`: the hub writes the Beatport token itself after each login and
refresh, and the variable would hide every new one. If Beatport refuses the password
login, `hub beatport-login --paste-token` stores a token copied from Beatport's API docs
page instead. [docs/credentials.md](docs/credentials.md) has the details and Docker
examples.

### Spotify

Catalog search needs nothing: the hub searches anonymously through Spotify's web player.
For your own Liked Songs and playlists, register a Spotify app once (free; no client
secret, the hub uses PKCE):

1. Log in at <https://developer.spotify.com/dashboard> and **Create app** (any name and
   description).
2. Under **Redirect URIs**, add exactly `http://127.0.0.1:8888/callback` (Spotify refuses
   `localhost`; plain http is allowed only for loopback IPs). Tick **Web API** under
   "APIs used" and save.
3. Copy the **Client ID** into `[providers.spotify] client_id`, or
   `hub secrets set spotify.client_id`.
4. Run `hub spotify-login` on a machine with a browser. On a headless Pi, run
   `hub spotify-login --no-browser`, open the printed URL on any device, log in and paste
   the whole address the browser ends on (that page may fail to load; that is expected).
   You can also finish later, within an hour, with `hub spotify-login --paste-url "<url>"`.

Spotify's Development Mode limits (from its February 2026 migration guide): the app's
owner needs an active **Spotify Premium** subscription (the app stops working when it
lapses), a new developer gets one Client ID, and each app serves at most 5 users. To log
in with another account than the app owner's, add it under the app's **User Management**
in the dashboard. The Web API only serves the items of playlists you own or collaborate
on; followed playlists come through the anonymous web client (`web = "anonymous"`) or are
left out. `hub spotify-logout` removes the login; revoke the app's access at
<https://www.spotify.com/account/apps/>. Details:
[docs/credentials.md](docs/credentials.md#spotify).

## Providers

| Provider | Tag | What you get | Needs | Playable through (comment source) |
| --- | --- | --- | --- | --- |
| Local | none | Your folders (MP3, M4A/AAC, FLAC, WAV, AIFF, OGG) with their tags, artwork, BPM and key; searched in a local full-text index; rescanned every 5 minutes | `[[providers.local.paths]]` | the file itself |
| Engine DJ | `[EN]` | Your Engine DJ library (`<library>/Database2/m.db`, read-only, Engine DJ may stay open): playlists and folders in Engine's order, title, artist, album, genre, label, remixer, year, BPM, key, rating, length, date added and artwork; searched in the local full-text index; re-read when the database changes; Engine's own beat grids, cues and loops served with each file | `[providers.engine] library` | the file itself |
| YouTube | `[YT]` | YouTube Music songs (ytmusicapi) and YouTube videos (yt-dlp: DJ edits, bootlegs, sets); configured playlists | nothing | `ytdlp` (`← YT`), or an owned file (`← local`, `← EN`) |
| Spotify | `[SP]` | Catalog search through the web player (`web = "anonymous"`, unofficial); after `hub spotify-login`, your Liked Songs and playlists through the official Web API, synced every 10 minutes | nothing; your own Spotify app for your library | `beatportdl` by ISRC (`← BP`), then `ytmatch` (`← YT`), or an owned file (`← local`, `← EN`) |
| Beatport | `[BP]` | Catalog search with BPM, key and genre; your own playlists (My Playlists); the Top 100 overall and per genre; charts | a Beatport account | `beatportdl` (`← BP`), `ytmatch` (`← YT`), or an owned file (`← local`, `← EN`) |

Each provider is a plugin (an entry point in the `hub.providers` group) with its own
`[providers.<id>]` section, timeouts and rate limit, and can be turned off with
`enabled = false`. ytmusicapi, yt-dlp, the Beatport login flow and the Spotify web API are
unofficial and can break whenever the services change; keep the dependencies updated
(`uv lock --upgrade-package yt-dlp --upgrade-package ytmusicapi`, then `uv sync`).

## The download layer

When a player loads a track, the hub asks its resolvers, in `[resolve] order`, for audio
that is already there: your own file of that recording (`local`, by ISRC or artist,
title and length) or a file acquired earlier (`cache`). If there is none, the track goes
on Wanted, the player shows "Could not locate track", and the hub acquires it in the
background:

- **beatportdl**: Beatport tracks, through your Beatport account
  ([docs/beatportdl.md](docs/beatportdl.md)), and Spotify tracks whose ISRC finds the same
  version on Beatport.
- **ytdlp**: YouTube tracks.
- **ytmatch**: Spotify and Beatport tracks, by finding the same recording on YouTube
  Music.
- **command**: any downloader you are entitled to use, per provider.

`hub wanted` and the Wanted playlist show the progress; load the track again once it is
`resolved`. Failures for a passing reason are retried with growing pauses; the note says
why a track failed. [docs/download-layer.md](docs/download-layer.md) explains the
resolvers, the Wanted lifecycle and the configuration.

To fill the cache before a gig, `hub get` takes whole lists:

```sh
uv run hub get --dry-run https://www.beatport.com/chart/futurising-music-lisandro-mandrille-2026/906807
uv run hub get https://www.beatport.com/chart/futurising-music-lisandro-mandrille-2026/906807
uv run hub get --name "Friday" https://open.spotify.com/album/4m2880jivSbbyEGAKfITCa https://youtu.be/dQw4w9WgXcQ
uv run hub get --list
uv run hub get --remove "Friday"
```

Each track goes through the same chain as a load on the player, at most
`[downloads] workers` at a time (default: `[resolve] prepare_workers`). With the hub
running (`hub run` writes `data/hub.run.json` with its loopback address and an admin
token, readable by you only), `hub get` hands the lists to it; otherwise it runs the core
itself, without the players. Lists are stored, so an interrupted one continues at the next
start.

Know the limits:

- **YouTube audio is lossy.** YouTube streams AAC at about 128 kbps, which the hub keeps
  as it is (M4A, never re-encoded), or, rarely, only Opus, which Engine does not play and
  the hub transcodes (a second lossy step). Fine to fill a gap, not a replacement for a purchased file on a club system.
- **Matching can be wrong, and often finds nothing.** `ytmatch` accepts a match only
  above `min_confidence` and rejects live versions, covers, sped-up uploads and DJ mixes,
  so many tracks stay on Wanted. A wrong version can still slip through; listen before
  you play it out. Every decision is logged in `data/resolvers/ytmatch/matches.jsonl`.
- **beatportdl needs a Beatport streaming plan** and gets only what the plan includes:
  lossless FLAC and 256 kbps AAC need Professional, 128 kbps AAC needs Advanced (or
  Essential, through the HLS stream and ffmpeg). For some accounts Beatport refuses
  beatportdl's login ([issue #109](https://github.com/unspok3n/beatportdl/issues/109)).
- **The first load of a new track waits for the download.** With a known length it
  plays once its audio is there (stream on load): an M4A for AAC sources (YouTube,
  Beatport `high`), else a WAV, whose padding keeps the player's download alive for about
  4 minutes. `hub test-m4a` puts test files of both layouts in a "Hub tests" playlist to
  check them on the player. Downloads are stored in their original format under readable
  names in `data/audio/youtube/` and `data/audio/beatport/`.
- **Load time is transfer time.** The player downloads the whole file before it plays:
  prefer wired networking for lossless files.

### External tools

ytdlp and ytmatch run ffmpeg and a JavaScript runtime (Deno or Node.js); beatportdl runs
the beatportdl binary; party mode's tunnel runs cloudflared. `hub run` puts the tools it
manages first on PATH and, in the background, downloads the missing ones that a resolver
in `[resolve] order` needs, and cloudflared when party mode runs a tunnel. Startup and the
player never wait for a download; an acquisition that runs before its tool has landed
fails that attempt and is retried later, and the tunnel starts once cloudflared is there.

- **Where**: `[tools] dir`, default `<data_dir>/tools`, as `<tool>/<version>/` with a
  `manifest.json`. Meant for one hub process.
- **Verification**: every download is a pinned build checked against its SHA-256 before
  anything is unpacked; ffmpeg, Deno and cloudflared are then run once (`-version`,
  `--version`); beatportdl is never run as a check. `hub tools status` reports an install as verified when its files match
  the manifest by name and size.
- **prefer_system** (default true): a tool already on PATH wins, and Deno is not
  downloaded when Node.js is on PATH. `[tools.<name>] path` points at your own
  executable; `enabled = false` leaves a tool alone; `[tools] auto_download = false` never
  downloads (use `hub tools install`).
- `hub tools status` shows what is used; `hub check-config` reports missing tools without
  downloading; `hub tools update` moves managed installs to the pinned version.
  `hub tools install` without names downloads every enabled tool, cloudflared (about
  55 MB) included; `[tools.cloudflared] enabled = false` leaves it out.

The hub orchestrates tools you installed with accounts and plans you hold; it removes no
copy protection. The services' terms still apply to you: see
[docs/download-layer.md](docs/download-layer.md#legal-and-terms-of-service).

## Party mode

Song requests from the dance floor. Guests scan a QR code, give their name, and search
and request songs on their phone; the requests become the **Requests** playlist on the
players (first in the tree, ordered by votes, with who asked and their message in the
comment column), and their audio is fetched the moment they are requested. A DJ page on
the hub's computer moderates: decline, pin, mark played, block a guest, pause requests,
announce, start a new party.

```sh
uv run hub run --party        # or [party] enabled = true
```

The hub prints the DJ link (`http://127.0.0.1:8771/dj?t=...`, which signs you in: keep it
to yourself; without a terminal it goes to `<data_dir>/party/dj-link.txt`) and, once the
tunnel is up, the guest link with its QR code. The poster at
`http://127.0.0.1:8771/dj/poster` shows the QR code for printing or a screen on the hub's
computer.

The guest page reaches the phones through a [cloudflared](https://github.com/cloudflare/cloudflared)
tunnel: cloudflared on this computer connects out to Cloudflare (port 7844), so nothing
is opened for incoming traffic and guests can use the venue's Wi-Fi or mobile data. A
quick tunnel needs no account but gets a new address at every start; a named tunnel on
your own domain keeps one. The DJ page answers on 127.0.0.1 only and is never tunnelled.
[docs/party.md](docs/party.md) has the configuration, the tunnel modes, what guests and
the DJ see, the HTTP API and the security model.

## Docker

The image (Dockerfile) holds the core, hub-edge, ffmpeg, Node.js for yt-dlp and,
optionally, beatportdl. It runs on Linux hosts. Docker Desktop on Windows and macOS runs
containers in a VM where host networking does not put them on your LAN, so run the hub
natively there.

```sh
cd engine-link
mkdir -p config data                 # create them yourself, owned by you (uid 1000)
cp config.example.toml config/config.toml
#   edit it: [server] data_dir = "/data" (a relative one would point into the read-only
#   /config), Local roots under "/music"; in compose.yaml, your music folder for /music
docker compose build
docker compose run --rm hub hub check-config
docker compose up -d
docker compose logs -f hub
```

- compose.yaml uses **host networking**: the SC LIVE 4's discovery broadcast never
  reaches a container on Docker's default bridge network. Open UDP 11224 and TCP
  50010/50020 in the host firewall, for the LAN only. compose.yaml also shows the
  published-ports alternative with its caveats.
- The build downloads enginedj-eaas from GitHub, so it needs internet access. Without
  Compose: `docker build -t engine-link-hub .`.
- **beatportdl**: build with `BEATPORTDL_VERSION=1.0.7` (in `.env` or the environment; the
  Dockerfile also takes `--build-arg BEATPORTDL_VERSION=1.0.7`). It downloads the release
  binary for amd64 or arm64.
- **Tools**: the image ships ffmpeg and Node.js, so with the default `prefer_system` the
  hub uses those and downloads nothing for YouTube; beatportdl, when it is not built in
  and `beatportdl` is in `[resolve] order`, is downloaded into `/data/tools`.
- **Secrets**: the container has no OS keyring. Put them in a `.env` file next to
  compose.yaml (`chmod 600`; compose.yaml passes them on), or store them in the data volume
  with `docker compose exec hub hub secrets set beatport.password`. Never set
  `BEATPORT_TOKEN`.
- **Volumes**: `/config` (read-only, config.toml), `/data` (database, audio cache,
  secrets: back it up) and `/music` (read-only). The hub runs as uid/gid 1000; change it
  with `user:` in compose.yaml or the `HUB_UID`/`HUB_GID` build args.
- **Health**: the container is healthy when hub-edge answers `/ping` on port 50020. With
  `[server] bind_ip` set, set `HUB_HEALTHCHECK_URL` to `http://<bind_ip>:50020/ping`.
- **Raspberry Pi**: build on the Pi itself, or on a PC with
  `docker buildx build --platform linux/arm64 -t engine-link-hub:arm64 --load .`
  (the Go stage cross-compiles; the Python stage needs QEMU binfmt support on the PC).

## Networking and firewall

- **Ports**: UDP 11224 (discovery: the player broadcasts, hub-edge answers), TCP 50010
  (the gRPC library service) and TCP 50020 (HTTP: `/ping` and track downloads). They are
  fixed: players expect the HTTP server on 50020, and a source that announced another
  gRPC port showed up on a Prime 4+ but failed with "No connection".
- **Firewall**: allow those three from your LAN only, inbound on the hub's machine (see
  the quick start). Never forward them on your router: they are unauthenticated by
  design, as in Engine DJ.
- **Same network segment**: the SC LIVE 4 finds sources with a broadcast to
  `255.255.255.255:11224` every 2 seconds, which routers do not forward. The hub and the
  player must be on one subnet: no guest Wi-Fi, no client (AP) isolation, no VLAN between
  them.
- **Several interfaces**: on a machine with Wi-Fi and Ethernet, VPN, Docker or Hyper-V
  adapters, set `[server] bind_ip` to the LAN address and `allow_clients` to the LAN, so
  hub-edge serves and answers discovery only there.
- **Wi-Fi**: the SC LIVE 4 has no Ethernet port; a USB Ethernet adapter on the player is
  what owners use when Remote Library downloads over Wi-Fi are too slow, and wired is the
  better choice at a gig. Engine OS does not support WPA3-only networks: use WPA2 or
  WPA2/WPA3 mixed mode. A small travel router gives the hub and the player their own
  network anywhere.
- **Party mode** needs no incoming port: cloudflared connects out to Cloudflare on port
  7844 (TCP with the default `http2`, UDP with `quic`). A network that lets only web
  traffic out blocks it ([docs/party.md](docs/party.md#when-the-network-is-strict)). With
  `[party] lan = true`, allow TCP 8770 (the guest page) from the LAN. The DJ page (8771)
  listens on 127.0.0.1 only.
- **One EAAS host per machine**: never run the hub on a computer where Engine DJ, another
  EAAS source (eaasd, eaas-probe, a reference server) or a second hub runs. They use the
  same ports; the discovery socket is shared, so players would see both, and hub-edge
  fails to bind TCP 50010/50020 (the hub then stops retrying and logs why).

## Protocol reference

- [docs/bridge-api.md](docs/bridge-api.md): the edge-to-core API and hub-edge's process
  contract.
- [edge/README.md](edge/README.md): hub-edge's internals and behaviour worth knowing.
- enginedj-eaas ([lesleyxyz/enginedj-eaas](https://github.com/lesleyxyz/enginedj-eaas)): `docs/PROTOCOL.md`
  (the protocol specification), `docs/ARCHITECTURE.md`, and the reverse-engineering
  findings under `re/findings/`, for example `01-discovery.md`,
  `05-track-and-http.md`, `06-search.md`, `07-events-sync.md` and
  `10-hardware-sclive4.md` (what a real SC LIVE 4 sends and accepts). Changes to
  enginedj-eaas go through its maintainer.
- [docs/protocol-notes.md](docs/protocol-notes.md): the Phase 0 notes written for the
  retired Python edge, kept as history; superseded by enginedj-eaas's `re/findings/`.

## Testing

```sh
uv sync                                   # includes the dev tools
uv run pytest -q                          # the Python suite; no network, no fixed ports
uv run pytest --live -m live -q           # tests against the real YouTube, Spotify and Beatport
uv run ruff check . && uv run ruff format --check .
cd edge && go vet ./... && go test ./...  # hub-edge, including edge/e2e
```

- `--live` runs the tests marked `live`. They need the network; the Beatport ones also
  need `BEATPORT_USERNAME` and `BEATPORT_PASSWORD` in the environment, the Spotify cookie
  test `SPOTIFY_SP_DC`, and the YouTube downloads a JavaScript runtime and ffmpeg.
  Without `--live` they are skipped, so the suite never depends on those services.
- `edge/e2e` runs the enginedj-eaas server with the bridge backend over a fake core and
  drives it with the enginedj-eaas client the way a player does: listing, paging,
  search, filters, GetTrack and downloads, change events. `scripts/build-edge.sh --test`
  runs the Go tests before building.
- The full stack: `tests/test_main.py` runs `run_hub` in-process (the Local provider over
  copies of the audio fixtures, the bridge and its token, ids that survive a restart, the
  startup and shutdown order, the CLI commands) and, when Go is installed, builds the
  real hub-edge into a temporary directory and runs it under the hub's supervision on free
  loopback ports with discovery off (`HUB_EDGE_PORTS=0,0,-1`). Without Go those tests are
  skipped.
- Every test listens on 127.0.0.1 with ports the system picks and sends no discovery
  broadcast, so it is safe next to a running hub or a live player setup. Never run
  anything on the default ports next to a live setup.

## Troubleshooting

- **The hub does not appear on the player.** Check that the hub's log says hub-edge is
  serving (`serving players`, with `discovery 11224`; `-1` means the discovery port could
  not be bound). Then the network: same subnet, UDP 11224 open in the firewall, no client
  isolation. A log line "discovery answers nobody: no local network matches
  HUB_EDGE_BIND/HUB_EDGE_ALLOW" means `bind_ip` or `allow_clients` does not match the
  player's network. On Windows, check that the network profile is Private.
- **The source appears, but selecting it fails** ("No connection"): TCP 50010 is blocked,
  or a machine with several interfaces announced the wrong one: set `bind_ip`.
- **hub-edge keeps failing.** `hub check-config` tells whether the binary runs. Exit code
  2 means an invalid environment (for example a `bind_ip` that is not an IPv4 address);
  repeated exit code 1 right after starting usually means another EAAS server holds the
  ports (Engine DJ, eaas-probe) or `bind_ip` is not an address of this machine.
- **"Could not locate track"** on a discovered track: it has no audio yet. It is on the
  Wanted list; `hub wanted` shows its status and the reason when it failed.
- **YouTube downloads fail**: "no JavaScript runtime found" in the log means yt-dlp lacks
  Deno or Node.js 22+ (`hub tools status`); otherwise update yt-dlp (`uv lock --upgrade-package yt-dlp`, then
  `uv sync`). Transcodes need ffmpeg (`hub tools status`).
- **Beatport shows as degraded** ("not logged in"): set `beatport.username` and
  `beatport.password`, or use `hub beatport-login`. `hub secrets list` shows what the hub
  can see; an `env` entry wins over the keyring and the file.
- **Spotify**: no Liked Songs or playlists means you have not run `hub spotify-login`, or
  the login expired or was revoked (the health and log say which; log in again). A
  redirect URI error at login: the app's Redirect URIs must list `redirect_uri` exactly.
  Another account than the app owner's: add it under the app's User Management. With `web = "cookie"`, "the sp_dc cookie was not accepted"
  means the cookie expired: copy a fresh one.
- **The player shows a new library and old ids no longer work**: the data directory or its
  database was lost or replaced, or `library_id` changed. Back up `data/`.
- **A Linux desktop asks to unlock the keyring**, or the hub runs as a service: set
  `HUB_SECRETS_KEYRING=0` and use `secrets.json` or environment variables.
- **More detail**: `[logging] level = "DEBUG"`, `json_logs = false` for readable lines, and
  `[edge] log_level = "debug"` for hub-edge.

## Security notes

- The bridge listens on 127.0.0.1 only, on a random port, behind a random bearer token
  made at each start and handed to hub-edge in its environment. The token never appears
  in the logs.
- The player-facing ports are unauthenticated by design, as in Engine DJ, and anyone who
  can reach them can browse your library and download its files. Restrict them with
  `allow_clients` (hub-edge drops other clients; loopback is always allowed), `bind_ip`
  and the firewall. **Never forward TCP 50010 or 50020** (or UDP 11224) to the internet.
- A download path from a player is an opaque token that the core looks up in its
  database; it never becomes a file path, and hub-edge rejects any other path form.
- Secrets never live in the config. They come from the environment, the OS keyring or
  `secrets.json` (mode 0600), never appear in log lines, and are not passed on to
  hub-edge. Keep `.env`, `data/` and YouTube cookie files private.
- Downloaders run without a shell, with track metadata passed as single arguments, and
  yt-dlp never fetches code from the network unless you allow it (`remote_components`).
- Party mode puts its guest page on the internet while the tunnel runs. That server
  serves only the guest page and its API, treats everything it receives as hostile
  (limits per guest and per address, strict bodies and headers, no HTML from guests) and
  never moderates; the DJ page is a second server on 127.0.0.1 only, behind the DJ token.
  See [docs/party.md](docs/party.md#security).
