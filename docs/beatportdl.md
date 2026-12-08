# beatportdl resolver

The `beatportdl` resolver makes Beatport tracks playable on the Live 4. When a Beatport
track (found through the Beatport provider) is wanted and has no audio yet, the hub's
background prepare loop downloads it with
[beatportdl](https://github.com/unspok3n/beatportdl), checks the file and stores it in the
audio cache. From then on the `cache` resolver serves it like any other file.
It also gets Spotify tracks from Beatport when their ISRC finds the same version there
([ISRC matching](#isrc-matching-spotify-tracks-from-beatport)).

beatportdl downloads with **your own Beatport account**, so it needs an active Beatport
streaming plan, and it can only get what that plan includes. It is your account and your
subscription: use it within Beatport's terms of use. The hub does not get around any
restriction. It runs the tool you installed, with the credentials you gave it, one track
at a time.

What each quality needs (from beatportdl's README):

| `quality` | You get | Beatport plan at least |
| --- | --- | --- |
| `lossless` | 44.1 kHz FLAC | Professional |
| `high` (default) | 256 kbps AAC (M4A) | Professional |
| `medium` | 128 kbps AAC (M4A) | Advanced |
| `medium-hls` | 128 kbps AAC (M4A) through the HLS stream; needs `ffmpeg` on PATH | Essential |

Engine plays FLAC and AAC in M4A directly, so the downloads are never transcoded: the
file is stored as beatportdl delivers it, in `<data_dir>/audio/beatport/` under a name
like `Artist A, Artist B - Title (Extended Mix) [12345678].m4a`. AAC (the default) also
lets the first load of a track play as an M4A while it downloads (stream on load);
with `lossless` that first load is a WAV.

## Your Beatport account

beatportdl logs in with your Beatport username and password. They are the ones the
Beatport provider already uses for search and browse, so you enter them once:

| Secret | Environment variable | Used by |
| --- | --- | --- |
| `beatport.username`, `beatport.password` | `BEATPORT_USERNAME`, `BEATPORT_PASSWORD` | the Beatport provider (discovery) and beatportdl (downloads) |

If the Beatport provider already logs in with your username and password, there is
nothing to do: downloads use the same account. Otherwise store them with the hub's
command line:

```sh
hub secrets set beatport.username
hub secrets set beatport.password
```

They go into the OS keyring (service `engine-link-hub`: Windows Credential Manager, or the
Secret Service of a Linux desktop) when there is one, and otherwise into
`<data_dir>/secrets.json` (mode 0600 on Linux). Environment variables work too and suit a
service or a container (see [Docker](#docker)).

For every run, the resolver looks up the username and the password in this order and takes
the first value it finds:

1. `beatport.<name>`: the variable `BEATPORT_<NAME>`, then the OS keyring, then
   `secrets.json`;
2. the `username` or `password` in your own `config_file`, if you set one (see
   [Configuration](#configuration)).

An empty variable counts as unset. There is no separate download account: the older
`beatportdl.username` and `beatportdl.password` secrets are not read any more. A change
in the keyring or in `secrets.json` applies to the next download
without a restart; a changed environment variable needs one.

The Beatport provider's `auth = "pasted-token"` login keeps a token, not a password, and
beatportdl cannot use that token. With that login, set the username and password for
beatportdl anyway.

### Docker

The repository's `compose.yaml` passes the account into the container from a `.env` file
next to it (never commit that file). The same file can choose the beatportdl release the
image installs; the image already has ffmpeg:

```sh
BEATPORT_USERNAME=you@example.com
BEATPORT_PASSWORD=your-password
BEATPORTDL_VERSION=1.0.7
```

A container usually has no OS keyring, so
`docker compose exec hub hub secrets set beatport.password` stores the value in
`/data/secrets.json` on the data volume instead. The environment is read first: a value in
`.env` wins over one stored that way.

## Setup on Linux

With `beatportdl` in `[resolve] order`, `hub run` downloads the pinned beatportdl release
for this OS and CPU into `<data_dir>/tools` by itself (verified by SHA-256, never run as a
check) unless one is already on PATH or set as `binary`; `hub tools install beatportdl`
does it by hand and `hub tools status` shows which one is used. The manual steps:

1. Download the binary for your machine from the
   [releases](https://github.com/unspok3n/beatportdl/releases) (v1.0.7 is the latest:
   `beatportdl-linux-amd64` or `beatportdl-linux-arm64`), make it executable and put it on
   PATH:

   ```sh
   install -m 0755 beatportdl-linux-amd64 ~/.local/bin/beatportdl
   ```

   The resolver looks for `beatportdl`, then the release asset names
   (`beatportdl-linux-amd64`, `beatportdl-linux-arm64`) on PATH. You can also set `binary`
   to the full path.

2. Give the hub your Beatport account, unless the Beatport provider already has it (see
   [Your Beatport account](#your-beatport-account)):

   ```sh
   hub secrets set beatport.username
   hub secrets set beatport.password
   ```

   For a service, the environment may be simpler, for example in the hub's systemd unit or
   an `EnvironmentFile`:

   ```sh
   BEATPORT_USERNAME=you@example.com
   BEATPORT_PASSWORD=your-password
   ```

   The `keyring` command that ships with the hub stores them in the OS keyring too:
   `.venv/bin/keyring set engine-link-hub beatport.username` (and `beatport.password`).

3. For `medium-hls` only: install ffmpeg (`apt install ffmpeg`).

## Setup on Windows

As on Linux, the hub downloads beatportdl by itself when it is missing. The manual steps:

1. Download `beatportdl-windows-amd64.exe` from the
   [releases](https://github.com/unspok3n/beatportdl/releases). Put it in a folder on PATH,
   under that name or renamed to `beatportdl.exe`, or set `binary` to its full path (a TOML
   literal string keeps the backslashes: `binary = 'C:\Tools\beatportdl\beatportdl.exe'`).
   Point `binary` at the real `.exe`, not at a `.bat`/`.cmd` wrapper. Windows runs batch
   files through `cmd.exe`, so the resolver refuses them.

2. Give the hub your Beatport account, unless the Beatport provider already has it (see
   [Your Beatport account](#your-beatport-account)). This stores it in Windows Credential
   Manager:

   ```powershell
   hub secrets set beatport.username
   hub secrets set beatport.password
   ```

   Or in the environment the hub runs with:

   ```powershell
   [Environment]::SetEnvironmentVariable("BEATPORT_USERNAME", "you@example.com", "User")
   [Environment]::SetEnvironmentVariable("BEATPORT_PASSWORD", "your-password", "User")
   ```

   The `keyring` command that ships with the hub works too:
   `.venv\Scripts\keyring.exe set engine-link-hub beatport.username` (and
   `beatport.password`).

3. For `medium-hls` only: install ffmpeg and put `ffmpeg.exe` on PATH.

You do not need to run beatportdl by hand first. If you already did, its own
`beatportdl-config.yml` can stay where it is: the hub never reads or changes it, unless you
point `config_file` at it (see below).

## Configuration

```toml
[resolve]
order = ["local", "cache", "beatportdl", "ytdlp", "ytmatch"]

[resolvers.beatportdl]
quality = "high"       # high (default) | lossless | medium | medium-hls
# binary = "/opt/beatportdl/beatportdl-linux-amd64"
# timeout_s = 600
# max_parallel = 1
# isolate = true
# config_file = "/home/you/.config/beatportdl/beatportdl-config.yml"
# proxy = "http://user:password@127.0.0.1:8080"
```

With this order, a Beatport track is served from local files first, then from the cache.
Otherwise the prepare loop tries beatportdl. Only when beatportdl cannot help (for
example a track your plan does not cover) does it fall back to `ytdlp`/`ytmatch`. The chain
stops at the first resolver that makes the track playable.

| Setting | Default | Meaning |
| --- | --- | --- |
| `binary` | look on PATH | A path or a name on PATH, or an argv prefix such as `["/usr/bin/python3", "/opt/wrapper.py"]` (use absolute paths; the tool runs in a job directory). Unset: `beatportdl` (`beatportdl.exe`), then the release asset names for this OS and CPU. |
| `quality` | `high` | beatportdl's `quality` option (table above). Unset with `config_file`: that file's quality. |
| `timeout_s` | `600` | One run. A run that takes longer is killed with its child processes, and the download is retried later. Keep it below the chain's 900 s prepare timeout. |
| `max_parallel` | `1` | How many beatportdl runs at once. Two requests for the same track always share one run. |
| `isolate` | `true` | Run a private copy of the executable from `<data_dir>/resolvers/beatportdl/bin`. See "How a run works". Ignored for an argv-list `binary`. |
| `config_file` | none | Your own `beatportdl-config.yml`, used as the base of every run's config: your tag mappings, key system, cover size and proxy apply. Its username and password are used only when neither `beatportdl.*` nor `beatport.*` has them (the secrets win). The hub reads it, never writes it. |
| `proxy` | none | beatportdl's `proxy` option, for Beatport API calls (beatportdl ignores `HTTPS_PROXY` there). It may hold a password: it is kept out of logs. |
| `work_dir` | `<data_dir>/resolvers/beatportdl/jobs` | Where the per-run working directories go. |
| `match_isrc` | `true` | Also acquire tracks of `match_providers` through their ISRC's Beatport match (below). |
| `match_providers` | `["spotify"]` | Providers whose tracks are matched by ISRC. |
| `match_min_confidence` | `0.85` | The lowest match score (0 to 1) accepted. |
| `match_duration_tolerance_s` | `3.0` | Lengths may differ by at most this many seconds. |
| `match_negative_ttl_s` | `604800` (7 days) | How long a "no match" is remembered before the ISRC is looked up again. |

The username and password are read for every run, as described in
[Your Beatport account](#your-beatport-account). If neither `beatportdl.*` nor
`beatport.*` has them and there is no `config_file`, the resolver says so once in the log,
and each Beatport track falls through to the next resolver.

## ISRC matching: Spotify tracks from Beatport

Spotify tracks carry ISRCs, and so does Beatport's catalog. With `match_isrc` (on by
default) the resolver also handles tracks of `match_providers` that have an ISRC, and since
it comes before `ytmatch` in the recommended order, a Spotify track is tried on Beatport
before YouTube:

1. The ISRC is looked up through the running Beatport provider, with its login, its rate
   limit (2 requests per second per host) and the registry's circuit breaker: the
   catalog's `isrc` filter on `catalog/tracks/`, else a search for the ISRC. Only Beatport
   tracks whose own ISRC is that one count (one recording can be on several releases).
2. Each is checked with ytmatch's scorer: artist and title must agree, the version too (an
   Extended Mix never stands in for a Radio Edit, a remix or dub only for itself), and the
   lengths must be within `match_duration_tolerance_s`. Below `match_min_confidence` it is
   no match.
3. The best match's BPM and key go on the Spotify track's rows at once, downloaded or
   not: Beatport's values replace ReccoBeats' and Spotify's estimates (the track's
   `bpm_source`/`key_source` read `beatport`; kept in the `track_metadata` table), and the
   lists showing the track are refreshed.
4. The best match is downloaded like a Beatport track, stored as `beatport:<id>` (the
   Beatport provider's own copy plays it too) and linked to the Spotify track. The comment
   column then reads `[SP] ← BP`. If beatportdl refuses it (plan, territory), the next
   release of the recording is tried once.

When Beatport has no confident match, the note says why, the miss is remembered for
`match_negative_ttl_s` in `<data_dir>/resolvers/beatportdl/isrc-negative.json`, and
`ytmatch` takes the track. Without Beatport credentials (or with the Beatport provider
off or logged out) nothing is looked up and `ytmatch` takes over without a warning. A
Beatport rate limit or outage is a passing failure: `ytmatch` still gets its turn, and
the run is retried later only when nothing made the track playable. This also works for a
track streamed on load: stream on load acquires through the same chain.

The ISRC filter of `catalog/tracks/` is in Beatport's API documentation but has not been
checked with an account; the result check above makes an ignored filter harmless. With
`BEATPORT_USERNAME` and `BEATPORT_PASSWORD` set, `uv run pytest --live -k isrc` checks it
against the real catalog.

## How a run works

beatportdl takes only URLs on its command line. Everything else, including where it saves
files, comes from `beatportdl-config.yml`. It looks for that file and for its token cache
`beatportdl-credentials.json` in the working directory and next to its executable.
v1.0.7 checks next to the executable first; newer builds check the working directory
first. For each track the hub:

1. creates a fresh job directory (mode 0700). In it goes a generated
   `beatportdl-config.yml` (mode 0600) with your credentials, `quality`, a fresh download
   directory inside the audio cache, `track_file_template: "{id}"`, no per-release folders
   and no progress bars. Next to it goes a copy of the hub's token cache;
2. runs `beatportdl https://www.beatport.com/track/<slug>/<id>` there: no shell, stdin
   closed, output captured up to a bounded size, a timeout, and the whole process tree
   killed if it overruns or the hub stops;
3. keeps a new or refreshed login token in `<data_dir>/resolvers/beatportdl/`, so the next
   run does not log in again;
4. looks for the audio file (normally `<id>.flac` or `<id>.m4a`) and checks that it parses
   as audio of that type. It then moves the file into the content-addressed cache as
   `beatport:<id>`, with source `beatportdl:<id>`;
5. always deletes the job directory, which holds the password, and the download
   directory. Job directories left by a crash are removed when the resolver next starts,
   and the audio cache clears its own stale work directories.

With `isolate`, the hub runs its own copy of the beatportdl executable, and refreshes the
copy when you update the original. beatportdl's first interactive run saves your config
and token next to the executable, and v1.0.7 would read those before the hub's per-run
config. With the copy, they are never read.

beatportdl reports problems only as text, and its exit status means little: v1.0.7 always
exits with status 1 once stdin is closed. So the hub decides from the file it finds and
from the output:

| beatportdl says | Result for the track |
| --- | --- |
| a playable file, verified | stored and served (a tagging error after the download is only logged) |
| `beatport: login: ...` refused (HTTP 4xx, no session cookie, ...) | not acquirable: "beatportdl: login failed (HTTP 403); check the beatport.username and beatport.password secrets", or "... check the username and password in config_file" when that file supplied them |
| `404 - No Track matches ...`, `Territory Restricted`, `403 - You do not have permission ...`, `400 - Requested quality is not available` | not acquirable; the chain moves on to the next resolver |
| `load config: ...` (no credentials, `ffmpeg not found`, invalid value) | not acquirable, with a hint |
| a file Engine cannot play | not acquirable, with a hint to change `quality` |
| network errors, HTTP 5xx, HTTP 429 (honouring "Expected available in N seconds"), a crash, a broken file, a timeout | transient: retried later with backoff |

The reason appears in the Wanted list's note and in the log. Passwords and the proxy are
removed from both, and so are the query strings of signed download URLs.

## Troubleshooting

- **"no Beatport credentials"**: `beatport.*` has no username and password, and there is
  no `config_file`. Set `beatport.username` and
  `beatport.password` (see [Your Beatport account](#your-beatport-account)).
- **"login failed"** while the Beatport provider logs in fine: the provider may be using
  `auth = "pasted-token"`, which beatportdl cannot use; check `beatport.username` and
  `beatport.password`.
- **"login failed (HTTP 403)"** with a correct password: Beatport refuses beatportdl's
  password login for some accounts. This is
  [beatportdl issue #109](https://github.com/unspok3n/beatportdl/issues/109), still open.
  Check the credentials first; otherwise wait for a beatportdl update.
- **"your Beatport plan does not allow this download"** or **"quality ... is not
  available"**: lower `quality` (`high`, `medium` or `medium-hls`, depending on your plan).
- **"beatportdl reported a download, but no audio file arrived"**: beatportdl read another
  config. Keep `isolate = true`. With an argv-list `binary`, remove the
  `beatportdl-config.yml` next to the executable.
- **"cannot run ... (the private copy ...)"** on Linux: the data directory is on a `noexec`
  mount. Set `isolate = false`, and do not keep a `beatportdl-config.yml` next to the
  executable.
- Debug logging shows the last lines of beatportdl's output for each run, with secrets
  removed.
