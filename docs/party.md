# Party mode: song requests from the dance floor

Guests scan a QR code, type their name, search and request songs from their phone. The
requests show up on the SC LIVE 4 as a **Requests** playlist, with BPM and key, ordered by
votes, and their audio is fetched the moment they are requested, so they load instantly.
A DJ page on the hub's computer moderates the night.

The guest page is reached through a [cloudflared](https://github.com/cloudflare/cloudflared)
tunnel: the guests' phones talk to Cloudflare over HTTPS, and cloudflared on the hub's
computer keeps a few outgoing connections to Cloudflare (port 7844). Nothing listens on the
venue's network and nothing has to be opened for incoming traffic, and it works whether
guests are on the venue's Wi-Fi or on mobile data.

## Quick start

```powershell
uv run --no-sync hub run --party
```

`--party` turns party mode on for this run; `[party] enabled = true` turns it on for every
run. The hub starts as usual, plus:

- the guest page on `http://127.0.0.1:8770`, published through a quick tunnel at a
  `https://<random>.trycloudflare.com` address. The guest link (that address with the
  party code, `/?k=<code>`) is logged, and printed with its QR code on the console;
- the DJ page at `http://127.0.0.1:8771/dj?t=<token>`. This link signs you in, so it is
  never logged: it is printed on the console when stderr is a terminal, else written to
  `<data_dir>/party/dj-link.txt` (readable by you only); `open_browser = true` opens it.
  Open it on the hub's computer: it shows the QR code, the queue and the controls;
- the poster at `http://127.0.0.1:8771/dj/poster`: print it, or show it full screen on a
  TV or projector connected to the hub's computer. Like the DJ page it opens only on that
  computer (loopback, DJ cookie): another device cannot show it, so photograph or print
  the QR code for a tablet.

On the player, pick the hub as source: **Requests** is the first playlist.

cloudflared is a managed tool like ffmpeg (`[tools.cloudflared]`): when it is not on PATH,
`hub run` downloads it in the background (about 55 MB, pinned and SHA-256 verified), and
the tunnel starts once it is there; until then the DJ page says "cloudflared not found"
and the poster waits. To install it yourself: `winget install Cloudflare.cloudflared`, or
`[party.tunnel] binary`.

> **A quick tunnel gets a new address at every start** (and whenever cloudflared
> restarts). Print the poster after the hub has started, or show the poster page on a
> screen (it follows the address). For a QR code you can print days ahead, use a named
> tunnel (below). A quick tunnel is Cloudflare's free test service: no uptime guarantee,
> and at most 200 requests in flight.

A restart of the hub continues the current party: the same code, the queue and the guests
(their cookies still work). **New party** on the DJ page starts the next one: a new code,
an empty queue, and every guest joins again.

## Configuration

```toml
[party]
enabled = false              # or: hub run --party
title = "Song requests"      # on every page, 1 to 60 characters (the DJ page can rename it)
playlist_title = "Requests"  # the playlist on the players, 1 to 40 characters
guest_port = 8770            # 127.0.0.1: the tunnel's origin; 0 = any free port
dj_port = 8771               # 127.0.0.1 only, never tunnelled; must differ from guest_port
lan = false                  # also serve the guest page on the LAN
require_code = true          # the QR link carries the party code (?k=...)
search_providers = []        # e.g. ["engine", "local", "beatport", "spotify"]; [] = all
max_results = 30             # results a guest sees per search (1 to 100)
search_deadline_ms = 2500    # a guest's search waits this long for the providers
searches_per_minute = 30     # per guest
max_open_per_guest = 3       # requests waiting to be played, per guest
cooldown_s = 45              # between two requests of a guest; 0 = none
allow_messages = true        # a dedication with a request, shown to the DJ
max_message_chars = 80       # 1 to 280
show_requesters = true       # guests see who requested what
show_messages = false        # guests see each other's messages (the DJ always does)
mark_played_on_load = true   # loading a request on a deck marks it played
show_dj_picks = true         # other tracks loaded from the hub: played, "DJ's pick"
hide_explicit = false        # leave out tracks a provider marks explicit
blocked_words = []           # names and messages containing these are refused
open_browser = false         # open the DJ page at start

[party.tunnel]
mode = "quick"               # quick | named | off
protocol = "http2"           # http2 (TCP 7844) | quic (UDP 7844) | auto
hostname = ""                # named: the public hostname routed to guest_port
# binary = "C:/tools/cloudflared.exe"   # unset: [tools.cloudflared], then PATH
ready_timeout_s = 45.0       # no connection by then: cloudflared is restarted
restart_initial_s = 2.0      # first restart delay; doubles up to restart_max_s
restart_max_s = 60.0
stop_timeout_s = 5.0         # graceful stop, then it is killed
```

`config.example.toml` has the same options with longer comments.

### A fixed address: named tunnel

With a Cloudflare account and a domain on Cloudflare:

1. Zero Trust dashboard → Networks → Tunnels → Create a tunnel (cloudflared). Copy the
   token from the install command.
2. Public hostname: e.g. `requests.example.com` → service `http://127.0.0.1:8770`
   (the **guest** port; never the DJ port). Leave its HTTP Host Header setting empty: the
   guest server checks a write's `Origin` against the `Host` it receives.
3. `uv run --no-sync hub secrets set party.tunnel_token` and paste the token
   ([credentials.md](credentials.md)).
4. `[party.tunnel] mode = "named"`, `hostname = "requests.example.com"`.

The QR code then never changes. Turn on `require_code` anyway: the code changes with each
new party, so last month's poster does not let anyone in. Without the token or the
hostname the tunnel does not start, and the DJ page says why.

The token reaches cloudflared in its environment (`TUNNEL_TOKEN`), never on its command
line, and is masked in the hub's log, cloudflared's own lines included.

cloudflared runs with the hub's own config file (`<data_dir>/party/cloudflared.yml`,
rewritten at each start), so a `~/.cloudflared/config.yml` on the same computer cannot
add ingress rules or change what is published. On Windows it is tied to the hub with a
job object: it ends with the hub, even when the hub crashes. `hub tools update` without
names leaves cloudflared out until it is installed (`hub run --party` or
`hub tools install cloudflared`).

### Without a tunnel: the LAN

`[party.tunnel] mode = "off"` and `[party] lan = true`: the guest page listens on
`[server] bind_ip` (or every interface when it is unset), and the QR code carries
`http://<LAN address>:8770/?k=<code>`. Only guests on the same network can reach it, and
the hub's firewall must let TCP 8770 in from the LAN, for example on Windows:

```powershell
New-NetFirewallRule -DisplayName "Discovery Hub (party guest page)" -Direction Inbound -Profile Private `
  -RemoteAddress LocalSubnet -Protocol TCP -LocalPort 8770 -Action Allow
```

With `mode = "off"` and `lan = false` the guest page is on `127.0.0.1` only: there is no
guest link, and the poster waits.

### When the network is strict

- Both protocols connect to Cloudflare on port 7844: `http2` (the default) over TCP,
  `quic` over UDP. `auto` tries quic first. A quick tunnel also asks
  `api.trycloudflare.com` for its address over HTTPS (TCP 443).
- A network that lets only web traffic out (TCP 80 and 443) blocks the tunnel: put the
  hub's computer on a phone hotspot, or use the LAN.
- A proxy that inspects TLS breaks cloudflared's connection. The DJ page shows the
  tunnel's state and last error.
- Some company networks block `*.trycloudflare.com` for their own Wi-Fi: guests then use
  mobile data, or use a named tunnel on your own domain.

The tunnel's states, as the DJ page shows them: `starting`, `up` (a connection to
Cloudflare is registered), `down` (cloudflared exited; it is restarted) and `error`
(cloudflared is missing or cannot start, registered no connection within
`ready_timeout_s`, or a named tunnel lacks its token or hostname). After a failure the
next start waits `restart_initial_s`, doubling up to `restart_max_s`; a run that stayed up
for a minute starts the backoff over. The party itself never waits for the tunnel.

## What guests see

1. **Join**: the party title, "What's your name?" (1 to 24 characters). Without the code
   from the QR link: "Scan the QR code at the party". The page keeps the code and the
   name on the phone, so opening it again without the code still joins.
2. **Search**: results from the hub's providers, merged across providers (one row per
   song), each with cover, title, artist, BPM, key, length and where it comes from
   ("DJ's library" for the DJ's Local and Engine DJ files). A song requested already
   shows its votes and can be upvoted instead. When a provider is still answering, the
   page asks once more after 1.5 seconds.
3. **Request**: with an optional message ("for Jan's birthday!"). Requesting a song
   someone else requested already adds the guest as one more requester (a vote), and
   counts against the guest's limits like a new request. The same song from another
   provider counts as the same request (same ISRC, or same artist, title and mix).
4. **Queue**: what is waiting, in queue order, with votes (one per guest per song); the
   guest's own requests, their place, and the DJ's note if declined; a banner when one
   of theirs is first in the queue or is being played ("Your song is up!"), and the DJ's
   announcement. A guest can take back an upvote, or withdraw their own request (the
   request stays while others back it), and change their name.
5. **Tonight**: what was played from the requests, newest first (the last 50).

Limits: `max_open_per_guest` queued requests per guest; `cooldown_s` from the guest's last
request (withdrawing one does not reset it); `searches_per_minute`. Upvotes have none.
A song played tonight answers "That one was played tonight already", one the DJ declined
"The DJ passed on that one tonight". The DJ can pause requests ("Requests are paused")
and block a guest, who can then still look and search but no longer request, vote,
withdraw or rename.

## What the DJ sees

**On the player**: the Requests playlist (first in the tree) holds the queued requests in
queue order (pinned first, then by votes, then oldest first). BPM and key are the best
the hub knows: the provider's (Beatport, the DJ's library), Spotify's via ReccoBeats, a
Beatport match found while fetching, or the players' own analysis. Engine's BPM/key
**Match** filters work on the list. The comment column carries the request, then the
row's usual comment (provider tag and audio source):

```text
NEXT · 3 votes · Anna, Tom +1 · for Jan! · [SP] ← YT
fetching · Ben · [BP]
```

In order: `NEXT` when pinned; `fetching` while its audio is acquired, `not found` when
acquisition failed; the votes when more than one; the first two requesters (`+N` more);
the first requester's message. Emoji and other symbols are left out (the player's font
may lack them), and the request's part is cut at 80 characters.

Loading a request onto a deck marks it played (also when the DJ loads the same song from
another source, matched by ISRC or artist, title and mix). It leaves the list.

**The DJ page** (`/dj`, refreshes every 3 seconds):

- the tunnel state and last error, the guest link, its QR code, copy and print buttons,
  and the local and LAN links;
- the queue, each request with votes, requesters and messages, availability (ready,
  fetching, failed and why) and a **fit** badge against a reference track: the newest
  load with a BPM or key, or one the DJ picks from the last 10 loads;
- actions per request: decline (with a note for the requesters, at most 120
  characters), pin as next and unpin, mark played, undo (back to the queue), remove (a
  guest may request it again);
- what was played and declined tonight; guests, with block and unblock;
- pause and resume requests, an announcement for every guest (at most 140 characters),
  rename the party, start a new party (new code, empty queue), export tonight's requests
  as CSV (time, status, artist, title, BPM, key, votes, requesters, messages).

## Fit hints

Against the reference track:

| Tempo change (half/double time counted) | points | | Key relation (Camelot) | points |
| --- | --- | --- | --- | --- |
| ≤ 2 % | 60 | | same key | 40 |
| ≤ 4 % | 45 | | adjacent (±1, same letter) | 32 |
| ≤ 6 % | 30 | | relative (same number, A↔B) | 32 |
| ≤ 10 % | 10 | | diagonal (±1 and A↔B) | 20 |
| more | 0 | | anything else | 0 |

`score` is the sum (0 to 100); with only one of BPM and key known, that part is scaled to
100. Labels: great ≥ 85, good ≥ 60, ok ≥ 35, else clash; "unknown" without BPM and key.
The tempo change is rounded to one decimal; a BPM outside 20 to 400 counts as unknown.

## Security

The guest page is on the internet while the tunnel runs. It is built for that:

- The guest server serves only the guest page (`/`, `/assets/<file>`) and `/api/*`.
  Moderation lives on a second server, the DJ server, on `127.0.0.1:<dj_port>`, which the
  tunnel never points at. It also requires the DJ token (cookie `party_dj`, set by
  `/dj?t=<token>`, or `Authorization: Bearer <token>`), refuses requests that came through
  Cloudflare or another proxy (`Cf-Connecting-IP`, `Cf-Ray`, `Cdn-Loop`, `Cf-Visitor` or
  `X-Forwarded-For` headers), clients that are not loopback, and a `Host` that is not
  `127.0.0.1`, `localhost` or `::1` (DNS rebinding).
- The DJ token is made once and kept in the database, so the DJ link stays valid across
  restarts; the cookie lasts 30 days. The link is printed on a terminal console or
  written to `<data_dir>/party/dj-link.txt`, never logged.
- Guests are identified by a random token in an HttpOnly cookie (`party_guest`, two
  days); the database keeps only its SHA-256. A new party makes every earlier guest join
  again. Blocking is per cookie: someone who clears it can join again under another name
  (block again; a new party changes the code).
- Writes need the `X-Party: 1` header and POSTs a JSON body (a cross-site form can send
  neither), and an `Origin`, when present, must name the request's host and port.
  Bodies are strict: an unknown field or a wrong type is a 400.
- Guests can only request tracks the server returned to one of their own recent searches
  (the last 600 results per guest): the client never supplies track metadata. Tracks are
  named by opaque handles, never by the hub's refs (a library ref holds a file path).
- A guest the DJ blocks loses their name and messages on the guest pages and the players;
  the DJ page keeps showing them.
- Limits per guest: requests, cooldown, searches, and 240 API calls a minute per guest
  cookie. Behind the tunnel every phone on the venue's Wi-Fi shares one public address, so
  the address (`Cf-Connecting-IP`, trusted only from a loopback peer; IPv6 per /64) gets
  only a flood ceiling of 3000 calls a minute, 600 a minute for API calls without a guest
  cookie (the page before joining) and 120 joins a minute, enough for a crowd scanning the
  poster at once.
- Strict headers: a Content-Security-Policy allowing only the page's own scripts and
  styles (covers from `https:`), `nosniff`, `no-referrer`, no framing, `no-store` on the
  pages and the API. Bodies are capped at 16 KiB. Every text is rendered as text, never as
  HTML. No access log: a guest's search never reaches the log.
- Names and messages are cleaned (control and invisible formatting characters such as
  bidi overrides, stacked combining marks, length) and checked against `blocked_words`.
  The DJ can block a guest. The CSV export defuses cells a spreadsheet would run as a
  formula.
- Nothing guests send reaches the players except through the Requests list.

## HTTP API

Errors are `{"error": "<message for the page>", "code": "<code>", "retry_after_s": n}`
with the status of the code (`hub/party/models.py`, `STATUS_OF`); `retry_after_s` is whole
seconds (null when there is no wait), and 429s carry a matching `Retry-After` header. An
unknown path is 404, a wrong method 405, a body over 16 KiB 413, and a fault in the hub
500 with code `internal` (the details go to the log only). Bodies are the models of
`hub/party/models.py`.

### Guest server (`127.0.0.1:<guest_port>`, tunnelled)

| Method and path | Body / query | Answer |
| --- | --- | --- |
| `GET /` | `?k=<code>` | the guest page (`static/guest/index.html`) |
| `GET /assets/<file>` | | the guest page's CSS, JS and icons |
| `GET /api/state` | | `GuestState` (`me` is null when not joined) |
| `POST /api/join` | `{"name", "code"}` | `GuestState`, sets the `party_guest` cookie |
| `POST /api/name` | `{"name"}` | `GuestState` |
| `GET /api/search` | `?q=<text>` (2 to 80 characters) | `SearchAnswer` |
| `POST /api/requests` | `{"ref", "message"}` | `RequestAnswer` |
| `POST /api/requests/<id>/vote` | `{"on": true}` | `GuestRequest` |
| `DELETE /api/requests/<id>` | | `204`: the guest's own request withdrawn (queued ones only) |
| `GET /api/queue` | | `QueueAnswer` |

The page polls `/api/queue` every 8 seconds (plus up to 1.2 s, so a room full of phones
does not poll in step) while visible, and at once after each write (quick tunnels do not
carry server-sent events). `pending: true` in a search answer means some providers are
still answering: the page asks again once after 1.5 seconds.

### DJ server (`127.0.0.1:<dj_port>`, loopback only)

| Method and path | Body / query | Answer |
| --- | --- | --- |
| `GET /` | | `303` to `/dj` |
| `GET /dj` | `?t=<token>` | sets `party_dj` and answers `303` to `/dj`; without a valid cookie: `401`, a page asking for the DJ link from `hub run`'s console |
| `GET /dj/poster` | | the printable poster (QR, address, three steps) |
| `GET /dj/assets/<file>` | | the DJ page's and poster's CSS and JS |
| `GET /dj/api/state` | `?reference=<ref>` | `DjState` |
| `POST /dj/api/requests/<id>` | `{"action", "note"}`: `decline`, `restore`, `played`, `unplay`, `pin`, `unpin`, `remove` | `DjRequest` |
| `POST /dj/api/guests/<id>` | `{"action"}`: `block`, `unblock` | `DjGuest` |
| `POST /dj/api/session` | `{"action", "text"}`: `pause`, `resume`, `announce` (`""` clears it), `rename`, `new` (an optional title) | `DjState` |
| `GET /dj/api/qr.svg` | | the guest link's QR code (SVG); `404` while there is no link |
| `GET /dj/api/export.csv` | | tonight's requests (UTF-8 with a byte order mark, for Excel) |

Everything but `/` and `/dj` needs the DJ token: without it the poster answers the
sign-in page and the rest `403`. The DJ page refreshes `/dj/api/state` every 3 seconds,
the poster every 10.

## Data

Migration `0008_party.sql`:

- `party_sessions`: one row per party: title, code, started/ended, paused, announcement.
  At most one has no end: the current party.
- `party_guests`: per session; `id` is the SHA-256 of the guest's token; name, blocked,
  created, last seen (written at most once a minute) and the last request (the cooldown's
  start).
- `party_requests`: per session, one per song (`UNIQUE (session_id, track_ref)`): the
  track as requested (JSON, with the BPM and key shown then), `isrc` and `match_key`
  (folded first artist, title and mix, "Original Mix" left out) for merging duplicates
  across providers, status (`queued`, `played`, `declined`, `withdrawn`), pinned, DJ note,
  played time.
- `party_supporters`: who backs a request: `kind` `request` (with the message) or `vote`;
  one row per guest and request.

A request's votes are its supporters; it is withdrawn when its last supporter leaves. The
DJ token is in `kv` (`party`, `dj_token`).

## How it fits in the hub

```text
 phones ──https──▶ Cloudflare ◀── cloudflared (supervised by hub run, outgoing port 7844)
                                        │ http://127.0.0.1:8770
                                        ▼
                         guest server (aiohttp)       DJ server 127.0.0.1:8771 (DJ token)
                                        │                       │
                                        └──── PartyService ─────┘
                                   │ search: ProviderRegistry (no Search History)
                                   │ request: HubCore.party_acquire → catalog, resolvers,
                                   │          Wanted + acquisition queue
                                   ▼
                       HubCore: the "Requests" playlist (hub/requests), first in the tree;
                       track_loading → PartyService.on_loaded (played)
```

- `hub run` starts party mode after the bridge and before hub-edge, so players see the
  Requests playlist from their first GetLibrary, and stops it in reverse.
- Guest searches go to the providers through the registry (its caches, rate limits and
  circuit breakers apply, and they share its cached pages with the players' searches)
  and never into Search History.
- A request goes into the catalog with the context `hub/requests`, then to the resolvers
  (within `[eaas] resolve_budget_ms`, at most 1.5 s; the guest's page waits for this):
  audio already there makes it ready at once; otherwise it goes on
  Wanted and its acquisition is queued immediately, whatever `[resolve]
  prepare_on_wanted` says, as for a track a player failed to load.
- Every change to the queue publishes one content change for the Requests playlist, so
  a player showing it refreshes; acquisition results refresh it too.
- The party never stops the hub or holds up a player: a party that fails to start (a
  port in use) is logged and the hub runs on without it; a call into the party that
  fails or takes over a second gives an empty Requests list. A missing cloudflared only
  stops the tunnel, which is retried.
