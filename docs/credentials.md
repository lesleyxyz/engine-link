# Credentials and secrets

Passwords, tokens and cookies never go in `config.toml`, and the config has no key for any
of them. The hub reads each secret by name, `<namespace>.<name>` (for example
`beatport.password`), from three stores.

## The three stores

The hub looks for a secret in this order and uses the first value it finds:

1. **Environment variable**: the name upper-cased, with dots and dashes turned into
   underscores: `beatport.username` is `BEATPORT_USERNAME`, `spotify.sp_dc` is
   `SPOTIFY_SP_DC`. The hub never writes these. An empty variable counts as unset, so a
   compose file can declare variables it leaves empty. A change needs a restart.
2. **OS keyring**: service `engine-link-hub`, with the secret's name as the user name
   (Windows Credential Manager, the macOS Keychain, or the Secret Service of a Linux
   desktop: GNOME Keyring, KWallet). It is used when Python's `keyring` package finds a
   usable backend. A keyring that does not answer within 5 seconds (an unlock prompt
   nobody sees) is skipped for the rest of the run. `--no-keyring` or
   `HUB_SECRETS_KEYRING=0` turns it off; the Docker image sets the variable.
3. **File** `<data_dir>/secrets.json`: a flat JSON object such as
   `{"beatport.password": "..."}`. The hub writes it atomically with mode 0600 on Linux
   and macOS, and logs a warning when other users can read it. On Windows it gets the
   permissions of its folder, so keep the data directory inside your user profile there
   (the keyring is normally used on Windows anyway).

`hub secrets set` stores a value in the keyring when one is usable, else in the file, and
keeps only one stored copy. `hub secrets delete` removes it from both; it cannot remove an
environment variable.

The hub reads secrets when it needs them, so a value changed in the keyring or the file is
picked up without a restart (beatportdl reads its login for every run; the Beatport
provider looks for a newer token while it has no usable one). Secret values never appear
in the hub's logs, and hub-edge does not inherit the secret variables.

## Managing secrets

Run these from the repository with `uv run hub ...` (or the `hub` of the virtual
environment). `--config PATH` (or `HUB_CONFIG`) decides which `data_dir`, and so which
`secrets.json`, is meant.

```sh
hub secrets list                          # the names you set, then the ones the hub manages
hub secrets set beatport.username         # prompts; the value is not echoed
hub secrets set beatport.password
hub secrets get beatport.password         # "set (keyring)", "set (file)", "set (env)" or "not set"
hub secrets get beatport.password --show  # prints the value itself
hub secrets delete spotify.sp_dc
```

`--value-stdin` reads the value from standard input instead of prompting (everything up
to the end, without the trailing line break), for scripts:

```sh
printf '%s' "$SP_DC" | hub secrets set spotify.sp_dc --value-stdin
```

`list` shows the names you set (`beatport.username`, `beatport.password`,
`spotify.client_id`, `spotify.sp_dc`, `party.tunnel_token`), then, under "Managed by the
hub (login)", the ones
the hub writes itself (`beatport.token`, `spotify.token`, `spotify.login_pending`), then
any other name that is set. `list` never prints values, and `set` notes when an environment variable will override
what it just stored.

### Moving to another computer

The OS keyring does not travel with the files. To take the secrets along, logins included
(so no new `hub spotify-login` is needed):

```sh
# old computer: copy the keyring's secrets into <data_dir>/secrets.json (plain text)
hub secrets export-to-file
# copy config.toml and the data directory (secrets.json included) to the new computer, then there:
hub secrets import-to-keyring     # moves them into its keyring and empties secrets.json
hub secrets list                  # all "set (keyring)"
```

Then delete the old computer's `secrets.json` copy (or the whole old data directory), and
anything you carried it on. Secrets set through environment variables are not exported:
set those on the new computer too. Without a usable keyring there, `import-to-keyring`
leaves them in `secrets.json`, which the hub reads as well.

## Which component needs what

| Secret | Environment variable | Used by | Needed when |
| --- | --- | --- | --- |
| `beatport.username` | `BEATPORT_USERNAME` | Beatport provider; beatportdl resolver | `[providers.beatport] auth = "password"` (the default), and for beatportdl |
| `beatport.password` | `BEATPORT_PASSWORD` | as above | as above |
| `beatport.token` | `BEATPORT_TOKEN`: **never set it** | Beatport provider | Never set by you: the hub writes it after each login and refresh, and `hub beatport-login` stores it |
| `spotify.client_id` | `SPOTIFY_CLIENT_ID` | Spotify provider, `hub spotify-login` | For your own library, unless `[providers.spotify] client_id` is set. Not really secret, but kept with the login |
| `spotify.token` | `SPOTIFY_TOKEN`: **never set it** | Spotify provider | Never set by you: `hub spotify-login` stores it (JSON) and the hub refreshes it |
| `spotify.login_pending` | - | `hub spotify-login --no-browser` | Written by a half-finished headless login (the PKCE verifier); removed when it completes |
| `spotify.sp_dc` | `SPOTIFY_SP_DC` | Spotify provider | Only with `[providers.spotify] web = "cookie"` |
| `spotify.totp_secret` | `SPOTIFY_TOTP_SECRET` | Spotify provider, web backend | Only when Spotify rotated its web player secret and the log asks for it |
| `party.tunnel_token` | `PARTY_TUNNEL_TOKEN` | Party mode's tunnel (cloudflared) | Only `[party.tunnel] mode = "named"`: see [Party mode](#party-mode) |

Needing nothing:

- **Local**: your folders.
- **YouTube**: YouTube Music and yt-dlp searches are unauthenticated. The optional
  `[resolvers.ytdlp] cookies_file` is a file path, not a secret in the store, but the file
  holds your YouTube login: keep it readable by the hub's user only.
- **Spotify catalog search** (`web = "anonymous"`, the default): an anonymous web player
  token. Your own Liked Songs and playlists need a login: see [Spotify](#spotify).
- **Party mode with a quick tunnel** (`[party.tunnel] mode = "quick"`, the default): no
  Cloudflare account.

### One Beatport account for both

The beatportdl resolver reads `beatport.username` and `beatport.password`, the Beatport
provider's login, from all three stores: you store it once and both use it. (The older
`beatportdl.username` and `beatportdl.password` names are not read any more.) beatportdl
logs in by itself and keeps its own token in
`<data_dir>/resolvers/beatportdl/`; it never uses `beatport.token`. With
`[resolvers.beatportdl] config_file`, the username and password in your own beatportdl
config are used when no secret is set.

### Do not set BEATPORT_TOKEN

The Beatport provider keeps its OAuth token as the secret `beatport.token`: it stores a
new one after every login and refresh, and `hub beatport-login` stores the one it gets.
An environment variable is read first and never written. With `BEATPORT_TOKEN` set, every
restart would start from the token in the variable (expired by then), and a token stored
by `hub beatport-login` would never be read. If `hub secrets list` shows
`beatport.token  set (env)`, remove the variable.

## Docker

The container has no OS keyring (the image sets `HUB_SECRETS_KEYRING=0`), so secrets come
from the environment or from `/data/secrets.json`. compose.yaml passes the variables
through from a `.env` file next to it, which Compose reads by itself:

```sh
# .env (keep it out of version control: chmod 600 .env)
BEATPORT_USERNAME=you@example.com
BEATPORT_PASSWORD=your-password
SPOTIFY_SP_DC=AQC...
```

The Spotify login is stored in the data volume by
`docker compose exec hub hub spotify-login --no-browser` (paste the address the browser
ends on). Or store secrets in the data volume, where they stay out of `docker inspect`:

```sh
docker compose exec hub hub secrets set beatport.username
docker compose exec hub hub secrets set beatport.password
docker compose exec hub hub secrets list
```

## Party mode

**The tunnel token** (`party.tunnel_token`) is the token of a Cloudflare tunnel of your
account, for `[party.tunnel] mode = "named"` (a fixed address for the guest page;
[party.md](party.md#a-fixed-address-named-tunnel) has the dashboard steps). Copy it from
the install command the Zero Trust dashboard shows for the tunnel (the long value after
`--token`), then:

```sh
hub secrets set party.tunnel_token      # paste the token; not echoed
```

The hub reads it when party mode starts (a change needs a restart) and hands it to
cloudflared in cloudflared's own environment as `TUNNEL_TOKEN`, never on its command line;
it is masked in the hub's log, cloudflared's lines included. Anyone holding it can run
your tunnel, that is, serve their own content at your hostname: treat it like a password.
If it leaks, delete the tunnel in the dashboard and create a new one. Without it a named tunnel does not start
(the DJ page says so), and the party runs on without a public address.

**The DJ token** is not a secret you set. The hub makes it the first time party mode
starts and keeps it in the database (`kv`); `hub run` prints the DJ link
(`http://127.0.0.1:<dj_port>/dj?t=<token>`) on its console, never in the log. The DJ page
answers on 127.0.0.1 only, but the link signs in: do not share it.

## Beatport login

The Beatport provider uses API v4 with your own account. Beatport has no self-service API
keys, so the hub logs in the way [beets-beatport4](https://github.com/Samik081/beets-beatport4)
does, with the public client id of Beatport's API documentation page. That flow is
unofficial: Beatport can change it at any time.

**Password login** (`[providers.beatport] auth = "password"`, the default): store
`beatport.username` and `beatport.password`. The provider logs in at startup, keeps the
token as `beatport.token`, refreshes it before it expires and logs in again when the
refresh is refused. Without credentials it reports itself as degraded ("not logged in")
and keeps serving what it has cached. To check a login right away:

```sh
hub beatport-login                                # prompts; an empty username uses the stored login
hub beatport-login --username you@example.com     # prompts for the password
printf '%s' "$PW" | hub beatport-login --username you@example.com --password-stdin
```

A successful login stores the token, and stores the username and password it was given,
so the hub can log in again by itself.

**Pasted token** (`auth = "pasted-token"`), when the password login does not work for
your account:

1. Log in on <https://api.beatport.com/v4/docs/> in a browser.
2. Open the browser's developer tools, Network tab, and find the request to
   `https://api.beatport.com/v4/auth/o/token/`. Copy its response: JSON with
   `access_token`, `refresh_token` and `expires_in`.
3. Run `hub beatport-login --paste-token`, paste the JSON and end the input with Ctrl-D
   (Ctrl-Z then Enter on Windows). Or pipe it in:
   `hub beatport-login --paste-token < token.json`.

The hub checks the token with Beatport (`/v4/my/account/`) before storing it and does not
store one Beatport rejects. It refreshes the token by itself when it came with a refresh
token; once the refresh is refused, paste a new one.

**beatportdl** logs in with the username and password itself, not with the hub's token.
For some accounts Beatport refuses that login with HTTP 403 ("beatport: login: request
failed with status code: 403",
[beatportdl issue #109](https://github.com/unspok3n/beatportdl/issues/109), open since
September 2025), and the track's Wanted note says the beatportdl login failed with HTTP
403. Check the credentials first; otherwise there is no workaround in the hub (beatportdl
has no pasted-token login), and Beatport tracks fall through to the next resolver
(`ytmatch`). See [beatportdl.md](beatportdl.md).

## Spotify

### Your library: a Spotify app and hub spotify-login

Catalog search needs nothing. For your Liked Songs and playlists the hub uses Spotify's
official Web API with your own developer app and the PKCE login flow, so there is no
client secret to keep:

1. Log in at <https://developer.spotify.com/dashboard> and **Create app** (any name and
   description).
2. Under **Redirect URIs**, add exactly `http://127.0.0.1:8888/callback`. Spotify refuses
   `localhost`, and plain http is allowed only for loopback IPs (`127.0.0.1`, `[::1]`).
   Tick **Web API** under "APIs used" and save. Another `redirect_uri` in
   `[providers.spotify]` must be listed there exactly as well.
3. Copy the **Client ID** (32 characters) into `[providers.spotify] client_id`, or
   `hub secrets set spotify.client_id`. No client secret is needed.
4. Run `hub spotify-login` on a machine with a browser: it opens Spotify's consent page
   and catches the redirect on `redirect_uri`. `--client-id ID` overrides the configured
   one.
5. Headless (a Raspberry Pi over SSH): `hub spotify-login --no-browser` prints the URL.
   Open it on any device, log in, and paste the whole address the browser ends on; that
   page may fail to load, which is expected. To finish later, within an hour:
   `hub spotify-login --paste-url "<the address>"`. The address must belong to the login
   attempt that printed the URL (its `state` is checked).

The login is stored as the secret `spotify.token` and refreshed by the hub; a running hub
picks up a new login by itself. Read access only: `user-library-read`,
`playlist-read-private` and `playlist-read-collaborative` (`[providers.spotify] scopes`).

Spotify's Development Mode limits, from its February 2026 migration guide:

- The app's owner needs an active **Spotify Premium** subscription; the app stops working
  when it lapses.
- A new developer gets one Client ID.
- Each app serves at most 5 users.

To log in with another account than the app owner's, add that account under the app's
**User Management** in the dashboard (the standard Development Mode rule). The Web API
serves the items of playlists you own or collaborate on only; followed playlists are read
through the anonymous web client (`web = "anonymous"`) or left out.

Logging out: `hub spotify-logout` removes `spotify.token` (a running hub notices and does
not write it back). To revoke the app's access on Spotify's side too, use
<https://www.spotify.com/account/apps/>.

### The sp_dc cookie (web = "cookie" only)

The optional web backend (`web = "anonymous"` or `"cookie"`) searches Spotify's live
catalog through the web player's private API, as
[SpotAPI](https://github.com/Aran404/SpotAPI) does. It is unofficial, not covered by
Spotify's developer terms, and can stop working without notice; your library through the
Web API keeps working whatever it does. `"anonymous"` needs nothing. `"cookie"` searches as your account:

1. Log in on <https://open.spotify.com> in a browser.
2. In the developer tools, open the cookies of `https://open.spotify.com` (Chrome:
   Application, Cookies; Firefox: Storage, Cookies) and copy the value of `sp_dc`.
3. `hub secrets set spotify.sp_dc` and paste it (the bare value; a leading `sp_dc=` is
   accepted too).

`sp_dc` is a long-lived login cookie: treat it like a password. Logging out of that browser
session ends it, and the hub then reports "the sp_dc cookie was not accepted".

`spotify.totp_secret` overrides the web player secret the hub ships (taken from SpotAPI),
which Spotify rotates. Set it only when the log says "the TOTP secret is probably outdated;
set SPOTIFY_TOTP_SECRET". Its format is `<version>:<b1>,<b2>,...` (the version, then the
secret's byte values) or the content of a `secretDict.json` as published for SpotAPI (the
highest version wins).

### BPM and key (no credentials)

Spotify's track data has no BPM or key, so the hub looks them up by Spotify track id in
the background: a search never waits for them. Your Liked Songs and playlists get them
after each library sync; search results get them on a later search.

1. Spotify's own audio-features endpoint, with your login and app. Spotify refuses it
   (HTTP 403) for apps created after 2024-11-27; the hub remembers that per Client ID
   for 180 days, says so in the provider's health, and stops asking.
2. [ReccoBeats](https://reccobeats.com), a free API without a key or login: the hub
   sends Spotify track ids (at most 40 per request, at most 2 requests per second), and
   nothing else.
3. Spotify's web player data is not used yet (the web player token is broken).

Found values are kept for 90 days, tracks no source knows for 7 days. Each row's source
is recorded with it (`bpm_source`, `key_source`: `spotify` or `reccobeats`). In
`[providers.spotify]`: `audio_features = "off"` skips Spotify's endpoint,
`reccobeats = false` skips ReccoBeats (both off: no BPM or key for Spotify tracks);
`features_batch_size` (1-40), `features_timeout_s` (one request) and
`features_sync_timeout_s` (filling the library after a sync) tune the fetching.
