# The download layer

Providers only discover tracks. The download layer makes them playable: it serves your own
files, acquires audio in the background with tools you installed and accounts you hold,
and keeps what it acquired in an audio cache. It sits entirely in the Python core
(`hub/resolve/`); hub-edge and the players see only a track with a file and an exact size.

## What happens when a player loads a track

1. The player sends GetTrack. hub-edge asks the core (`POST /track`, purpose `get_track`,
   [bridge-api.md](bridge-api.md)).
2. The core asks the resolvers in `[resolve] order`, within `eaas.resolve_budget_ms`
   (1 s), for audio that is already there: an owned file, or a cache entry (a finished
   file, or one still filling whose final size is known). Nothing is downloaded at this
   point, except in eager mode (below).
3. **Audio found**: GetTrack answers with the exact file size, and the player downloads the
   whole file from the HTTP port before playing it (the SC LIVE 4 sends no Range header),
   so load time is transfer time.
4. **No audio, known length** (`stream_on_load`, on by default): GetTrack answers at once
   with a file of fixed size (an M4A for AAC sources, else a WAV), the deck shows its
   loading bar while the hub acquires the audio, and the track plays once it is there.
   See [Stream on load](#stream-on-load).
5. **No audio otherwise** (no length, no resolver that acquires it, no ffmpeg for a WAV,
   too long for one file, or `stream_on_load = false`): the track goes on the **Wanted** list,
   acquisition is queued (`prepare_on_wanted`), and GetTrack fails at once: the player
   shows Engine's own "Could not locate track". Load it again once it is acquired;
   `hub wanted` and the Wanted playlist on the player show where it stands.

Apart from stream on load, acquisition runs in the background, never inside a player's
request, so a slow download never makes the player wait.

## Stream on load

The SC LIVE 4's download client (libcurl) asks GetTrack for the file size (a uint32, with
a 5 s deadline), then downloads the whole file with one `GET`: no Range requests, a 10 s
connect timeout, and an abort when fewer than 1,000 bytes/s arrive for 10 s (waiting for
the headers and the first byte included). There is no overall time limit: a slow but
steady download is waited for. Stream on load uses that. For a track that has no audio
yet but a known length (`duration_ms`), GetTrack succeeds at once with a file of fixed
size; its padding trickles at `trickle_bytes_per_s` (1,500; never below 1,200, so every
10 s carries well over 10,000 bytes) while the resolver chain acquires the audio. It is
the prepare loop's own acquisition (beatportdl, ytmatch, ytdlp, ... in `order`), run at
once, and never twice for one track: a background run under way is joined. Exactly the
announced number of bytes is ever sent, or the connection is aborted.

The format follows what the first resolver that would acquire the track delivers (each
resolver's `stream_hint`; `stream_format = "auto"`):

| Source | First load | Later loads |
| --- | --- | --- |
| AAC: YouTube (`ytdlp`, `ytmatch`: itag 140, about 128 kbps), Beatport `high`/`medium` | an M4A with `free` boxes, no WAV at all | the stored original M4A, at its exact size |
| FLAC (Beatport `lossless`), MP3, `command`, unknown | a WAV with a `JUNK` chunk (as before) | that WAV while it is cached |

`stream_format = "m4a"` or `"wav"` forces one format for every track.

### The M4A

```text
ftyp | free (free_bytes, trickled) | moov | mdat | free (fills to the announced size)
```

1. **At GetTrack** the size is announced as an upper bound: the track's length plus
   `max_length_diff_s`, at the source's highest bitrate (YouTube 130 kbps, Beatport `high`
   256 kbps), times `stream_margin` (1.06), plus a moov estimate (16 bytes per AAC frame
   and 8 KB) and the fixed boxes. When the exact size is known up front (yt-dlp's eager
   mode, which comes first when it is on), the real file is streamed progressively with no
   padding instead.
2. `ftyp` and a top-level `free` box of `free_bytes` (400,000; header included) go out at
   once, and the box's zeros trickle while the audio downloads. Every MP4 reader skips
   `free` boxes, at any position. The time budget is `free_bytes / trickle_bytes_per_s`
   (about 4.4 minutes).
3. When the original M4A is there, a small MP4 box parser (`hub/resolve/mp4box.py`) reads
   it. A fragmented (DASH) file, or one with more than one `mdat`, is remuxed first with
   `ffmpeg -c copy -movflags +faststart` (no re-encode), and the remux replaces it in the
   cache. Its `moov` is rebuilt for the new position: the same boxes without the top-level
   tags (`udta`, `meta`) and padding, every chunk offset (`stco`/`co64`) moved. The rest of
   the free box goes out at full speed, then `moov`, then the `mdat` byte for byte, then a
   trailing `free` box filling exactly to the announced size.
4. **The samples and the edit list are the stored original's**: this load and every later
   one (which serves the stored file) share one timeline, so cue points match. A decode of
   the streamed file and of the original gives the same PCM (tested with ffmpeg).
5. Only the original M4A is stored (in its readable place, below); the stream itself is a
   transient fill, served for 10 minutes after it ends and then deleted.
6. Audio that does not fit the announced size (it needs a trailing box of at least 8
   bytes, or exactly none), or that is not AAC in MP4 after all, aborts the connection; the
   download is kept and logged, and the next load plays it.

`hub test-m4a` writes a tone in exactly this layout (and the WAV below) and shows them in a
"Hub tests" playlist at the end of the library while they exist, so they load on the
player without a USB stick (`[debug] test_tracks = true` writes them at startup and always
shows the playlist; `hub test-m4a --remove` deletes them).

### The WAV

```text
RIFF | fmt  (PCM s16le, 44,100 Hz, stereo) | JUNK (zeros, junk_bytes) | data (round(duration_ms * 44.1) frames)
```

1. The RIFF and fmt headers and the JUNK chunk's header go out at once, then the JUNK
   bytes trickle while the audio is acquired.
2. ffmpeg decodes the audio to 16-bit, 44.1 kHz stereo. **Nothing is ever inserted or
   cut at the start**: sample 0 of the WAV is sample 0 of the source, so cue points stay
   valid. Audio longer than the announced length is trimmed at the end, shorter audio is
   padded with silence at the end; the log says by how much.
3. The rest of the JUNK chunk and the `data` chunk then go out at full speed.
4. The WAV is kept in the audio cache and linked to the track, so later loads serve it
   while it is cached; once it is evicted, the track is acquired again like any other.
   Earlier versions served such a WAV on every later load whatever happened ("always the
   same WAV"); at startup the hub ends that: a track whose original file is stored plays
   it again and its WAV is deleted, a WAV without its original stays until it is evicted.

Why a JUNK chunk: the size has to be fixed before the audio exists, and the bytes sent
while waiting must come before the audio without becoming part of it (any leading silence
would move every cue). A RIFF reader skips chunks it does not know, and JUNK is the chunk
meant for padding. If a player's WAV reader turned out not to skip JUNK, `junk_chunk =
"LIST"` pads with a `LIST`/`INFO` chunk holding one `ICMT` comment of zeros instead.
`hub test-wav OUT.wav [--seconds N] [--junk-bytes N] [--chunk JUNK|LIST]` writes a short
tone in that layout to a file.

### Both formats

- A length difference over `max_length_diff_s` (2 s) means the wrong recording was
  matched: the stream is aborted.
- When the acquisition fails, or the padding runs out before the audio is ready, the HTTP
  connection is aborted, never ended with a short body that looks complete. The player
  shows its network error, the track stays on Wanted with the reason, and the background
  acquisition goes on, so a later load finds the audio.
- Where it applies: a track with a known length, a resolver in `order` that acquires it
  (anything but `local` and `cache`), a file of at most 250,000,000 bytes, and for a WAV
  ffmpeg on PATH (about 10 MB a minute: a WAV takes more cache space than its original).
- hub-edge flushes every piece of a download to the player as it arrives
  (`edge/backend/media.go`, `WriteTo`), so the trickle reaches it steadily rather than in
  bursts.

```toml
[resolve]
stream_on_load = true
stream_format = "auto"       # "m4a" / "wav": one format for every track
free_bytes = 400000          # the M4A's free box; its budget is free_bytes / trickle_bytes_per_s
stream_margin = 1.06         # on the source's highest bitrate, for the M4A's announced size
junk_bytes = 400000          # the WAV's padding
trickle_bytes_per_s = 1500   # at least 1200
junk_chunk = "JUNK"          # or "LIST"
max_length_diff_s = 2.0
```

## Resolvers

| id | Serves | Acquires | Needs |
| --- | --- | --- | --- |
| `local` | Local tracks from their files; with `match_owned_files`, other providers' tracks from an owned file of the same recording | nothing | the Local provider |
| `cache` | everything acquired so far | nothing | nothing |
| `beatportdl` | (through `cache`) | Beatport tracks, with [beatportdl](https://github.com/unspok3n/beatportdl) and your Beatport streaming plan; Spotify tracks whose ISRC finds the same version on Beatport | beatportdl, a Beatport login, a streaming plan; see [beatportdl.md](beatportdl.md) |
| `ytdlp` | (through `cache`) | YouTube tracks (video ids), with yt-dlp | a JavaScript runtime (Deno 2.3+ or Node.js 22+); ffmpeg when a transcode is needed |
| `ytmatch` | (through `cache`) | tracks of other providers (by default all but YouTube and Local) by finding the same recording on YouTube Music and downloading it with yt-dlp; as a fallback, another upload of a YouTube track whose video is gone | as `ytdlp` |
| `command` | (through `cache`) | tracks of the providers you configure, with any program you name | that program |

- **local** matches by ISRC first, then by first artist and title with lengths within 2
  seconds. When a length is unknown, only a single unambiguous candidate counts. Among
  equal copies it prefers lossless files. A file whose size or modification time changed
  since GetTrack is refused, because the player was promised that exact size.
- **cache** keeps one file per distinct content (SHA-256), in the format the source
  delivered, with any number of tracks linked to it (a Spotify track and the YouTube
  video it matched play the same file). Files are named for people browsing the folder:

  ```text
  <data_dir>/audio/<source>/<Artist(s)> - <Title> (<Mix>) [<source id>].<ext>
  data/audio/beatport/K Motionz, Emily Makis - High Note (Extended Mix) [12345678].m4a
  data/audio/youtube/Artist - Title [dQw4w9WgXcQ].m4a
  ```

  `<source>` is the service the audio came from (`youtube`, `beatport`, else `other`);
  the names use the source's own title, artists and mix (never the display tag), made
  safe for Windows and Linux (reserved characters and device names, trailing dots and
  spaces, at most 150 characters and 240 UTF-8 bytes with the `[<source id>]` kept). A
  file without a title tag is tagged with that metadata (mutagen; the audio is never
  touched). Lookups go by track ref and content hash, so a rename is harmless. Files of
  the content-addressed layout of earlier versions (`<sha256[:2]>/<sha256>.<ext>`) are
  moved at startup: the new name is recorded first, then the file moved, so an
  interrupted move is finished at the next start; sizes and last-use times stay. Every
  file is checked to parse as audio of its type before it is stored, and files above
  250,000,000 bytes are refused. Above `resolve.audio_cache_max_bytes` (20 GiB) the least
  recently used files are evicted.
- **ytdlp** downloads an audio-only format and keeps it as YouTube delivers it: AAC in
  M4A (itag 140) is preferred over WebM/Opus and never converted (yt-dlp's fixup of a DASH
  M4A is a remux, `-c copy`). Only a video that has no format Engine plays (Opus only) is
  transcoded with ffmpeg to `transcode_to` (M4A at 192 kbps by default), which loses
  quality a second time.
- **ytmatch** prefers precision to recall: for a DJ, a radio edit instead of the extended
  mix, a live take or a sped-up upload is worse than nothing. It searches by ISRC, then by
  artists, title and mix, scores every candidate on artist, title, version and length,
  rejects live versions, covers, karaoke, nightcore, sped-up and DJ mixes, and below
  `min_confidence` (0.82) leaves the track on Wanted with a note saying why. A "no match"
  is remembered for `negative_ttl_s` (7 days). Every decision is appended to
  `<data_dir>/resolvers/ytmatch/matches.jsonl` for review. Matched audio is stored as
  `youtube:<video id>`, so the YouTube provider's own copy of that video plays it too.
- **beatportdl** runs one track at a time in a throwaway job directory with a generated
  config; [beatportdl.md](beatportdl.md) has the details and its error messages. With
  `match_isrc` (on by default) it also takes Spotify tracks (`match_providers`) that carry
  an ISRC: it looks the ISRC up through the Beatport provider (its login and rate limits),
  checks the version with ytmatch's scorer (mix name, length within
  `match_duration_tolerance_s`, artist and title; `match_min_confidence` 0.85), downloads
  the best match as `beatport:<id>` and links it to the Spotify track. No match is
  remembered for `match_negative_ttl_s` (7 days) and leaves the track to `ytmatch`, as does
  a missing Beatport login. Beatport gives every version of a recording the same ISRC,
  so the ISRC never vouches for the version: a version the titles leave unverified must
  be proven by the lengths. With `match_youtube` (on) it is also the last fallback of a
  YouTube track whose video is gone: a Beatport search by artists, title and mix,
  accepted at `match_text_min_confidence` (0.92) with both lengths known. The default
  `quality` is `high` (256 kbps AAC in M4A); `lossless` (FLAC) is still allowed. See
  [beatportdl.md](beatportdl.md#isrc-matching-spotify-tracks-from-beatport).
- **command** fills an argv template per provider (placeholders `{provider} {key}
  {web_url} {isrc} {artist} {artists} {title} {mix} {album} {label} {query} {out_dir}`),
  runs it without a shell and stores the audio file it leaves in `{out_dir}` (the one whose
  name best matches the title, else the largest). Track metadata is untrusted (anyone can
  title a YouTube video): each template element stays exactly one argument, a value that
  would start an argument with `-` is refused unless `--` comes before it in the
  template, and Windows `.bat`/`.cmd` files are refused because `cmd.exe` would re-parse
  their arguments.

### External tools

ytdlp and ytmatch need ffmpeg and a JavaScript runtime (Deno or Node.js); beatportdl needs
the beatportdl binary. The resolvers look them up on PATH at every job, so nothing has to
be configured: at startup `hub run` puts the tools it manages (`[tools] dir`, default
`<data_dir>/tools/<tool>/<version>/`, each with a `manifest.json`) first on PATH, then
downloads, in the background, the missing tools that a resolver in `[resolve] order`
needs, and puts each on PATH as it lands. Startup and the bridge never wait for that; a
job that runs before its tool is there fails with a configuration note and is retried.

Downloads are pinned builds verified against their SHA-256 before they are unpacked;
ffmpeg and Deno are run once (`-version`), beatportdl never is. With `prefer_system = true`
(the default) a tool on PATH wins and Deno is not downloaded when Node.js is on PATH.
Settings you made yourself (`[resolvers.ytdlp] ffmpeg_location` and `js_runtimes`,
`[resolvers.beatportdl] binary`) keep priority. `hub tools status` shows where each tool
comes from; `hub tools install` / `hub tools update` download by hand;
`[tools] auto_download = false` turns downloads off. In the Docker image ffmpeg and
Node.js are installed, so the system ones are used.

### The order

`[resolve] order` is both the order a GetTrack asks the resolvers and the order the
background loop tries them, except that each track tries its own service first (the
download fallbacks below). In each run the loop gives every resolver that handles the
track its turn, in order, and stops at the first one that makes the track playable, so
two resolvers never fetch the same recording. A resolver that cannot help (permanently)
or fails for a passing reason hands over to the next one. When the run ends without
audio and some resolver failed for a passing reason, the whole run is retried later.

The recommended order, as in `config.example.toml`:

```toml
[resolve]
order = ["local", "cache", "beatportdl", "ytdlp", "ytmatch"]
```

The default order is `["local"]`: owned files only, nothing is downloaded.

### Download fallbacks

Each track first tries its own service, then the others, in this order
(`FALLBACK_ORDER` in `hub/resolve/chain.py`; these resolvers are put in this order among
the places they hold in `[resolve] order`, every other resolver keeps its place):

| A track from | own service | then | then |
| --- | --- | --- | --- |
| Local | `local` (your file) | | |
| YouTube | `ytdlp`: that exact video | `ytmatch`: another upload of the same song (the failed video left out) | `beatportdl`: Beatport matched by artist, title and length (no ISRC on YouTube; `match_text_min_confidence` 0.92) |
| Beatport | `beatportdl` | `ytmatch`: the YouTube match | |
| Spotify (no download of its own) | `beatportdl`: Beatport by ISRC (bpmatch) | `ytmatch`: the YouTube match | |

`local` and `cache` come first for every track. A YouTube track's fallbacks run only when
its video failed **for good** (removed, private, region-locked, age-gated without cookies,
...): after a passing failure (network, rate limit) the video itself is retried instead,
so a network blip never downloads another upload. For Beatport and Spotify tracks the
next resolver takes over whenever one cannot help. The comment shows where the audio came
from, as below: `[YT] ← YT` (the video or another upload), `[YT] ← BP` (its Beatport
match).

### Where the audio came from

The comment column shows each discovered track's provider tag, then, once it has audio,
where that audio came from (`[display] source_format`, `" ← {source}"`):

| Comment | Meaning |
| --- | --- |
| `[SP]` | a Spotify track with no audio yet |
| `[SP] ← YT` | matched and downloaded from YouTube (`ytmatch`) |
| `[SP] ← BP` | its ISRC's Beatport match, downloaded with beatportdl |
| `[BP] ← BP` | downloaded with beatportdl |
| `[YT] ← YT` | downloaded with yt-dlp (`ytdlp`), or another upload of it (`ytmatch`) |
| `[YT] ← BP` | its video is gone; its Beatport match, downloaded with beatportdl |
| `[BP] ← local` | played from your own file of the same recording (`local`) |
| `[SP] ← cmd` | acquired by your `command` |

The hub records the resolver that made a track playable (the database table
`track_sources`): the one whose acquisition succeeded, or the one a load found the audio
with (`local` for an owned file). A track streamed on load keeps the source its audio was
acquired from. When a source is recorded, the lists showing that track (the list it was
last listed in, Wanted, its Search History entry; the collection when none is known) get
a content change, so a player re-reads the rows on screen; changes within a second share
one announcement. A sort by comment groups the rows by tag and source.

## The Wanted lifecycle

A Wanted entry has one of four states:

| Status | Meaning |
| --- | --- |
| `wanted` | a player tried to load it and there was no audio; queued for acquisition |
| `preparing` | an acquisition failed for a passing reason; the next try is scheduled |
| `resolved` | audio is there: the next load plays it |
| `failed` | no resolver could get it, or every try failed; the note says why |

```text
GetTrack, no audio ──► wanted ──► acquisition (prepare_workers at a time)
                         ▲            │
                         │            ├── playable ─────────────────► resolved
                         │            ├── passing failure, tries left ► preparing ──► (retry when due)
                         │            └── no resolver can help,
                         │                or max_attempts used up ──► failed
                         └──── a later load still finds no audio
```

- Every load of a track without audio counts as a request: the entry keeps when it was
  first added, the last request, the number of requests and where the track was loaded
  from (a search or a playlist).
- **Retries**: a run that ends without audio after a passing failure (network errors,
  rate limits, timeouts, a tool that crashed) is repeated, up to `max_attempts` (5) runs in
  all. The second run comes `retry_base_s` (300 s) after the first and each wait doubles
  (5, 10, 20, 40 minutes), or longer when a service asks for longer, never more than a day.
- **Permanent failures** (video removed, not on your Beatport plan, territory restricted,
  no confident match, a format Engine cannot play, a file over the size cap) are not
  retried: when every resolver that handles the track said so, the entry is `failed`.
- When a later load still finds no audio (a `failed` track, or a `resolved` one whose file
  was evicted from the cache), the entry goes back to `wanted` and acquisition starts over
  with fresh attempts: a resolver may be able to help now. A track waiting for a
  scheduled retry keeps its schedule.
- Jobs are stored in the database (`acquisition_jobs`), so attempts and schedules survive
  restarts; jobs a stopped hub left queued or running start again after the restart.
- With `prepare_on_wanted = false` nothing is acquired in the background (eager mode
  still applies): tracks only go on the list.

`hub wanted` prints the list, most recently requested first:

```text
Wanted: 2 of 2, most recently requested first
  STATUS     LAST REQUESTED   TIMES  TRACK
  failed     2026-10-25 21:14     1  Artist - Title (Extended Mix)  [beatport:12345678]
                                    note: beatportdl: ...; ytmatch: no confident match ...
                                    from: search:title extended
```

## hub get: whole lists

`hub get URL [URL ...]` acquires every track of a list ahead of time, through the same
chain a load on the player uses (`hub/core/downloads.py`); it has no downloader of its own.

| Service | Links |
| --- | --- |
| Beatport | `/chart/<slug>/<id>`, `/release/<slug>/<id>`, `/track/<slug>/<id>`, your playlists (`/library/playlists/<id>`, read through `my/playlists/<id>/tracks/`) and public ones (`/playlists/share/<id>`, `catalog/playlists/<id>/tracks/`) |
| Spotify | `open.spotify.com/playlist/...`, `/album/...`, `/track/...` and `spotify:` URIs. Playlists of your synced library come from the index; others through the Web API, which serves only playlists you own or collaborate on (since February 2026), else the web client when it is on. Albums need `hub spotify-login` (one track request each, for the ISRC) |
| YouTube | `/playlist?list=...` and YouTube Music `/browse/VL...` (the whole playlist), `watch?v=`, `youtu.be/`, `/embed/` (that one video, also when the link carries a `list=`) |

Each link is read by the provider that claims it (through the registry: its rate limit,
timeouts and circuit breaker apply; `[downloads] list_timeout_s`, at most
`[downloads] max_tracks` tracks), then each track, in source order and at most
`[downloads] workers` at a time over every list (0: `[resolve] prepare_workers`):

1. a resolver that already has its audio (`local`, `cache`): **already had**;
2. else the track's prepare job runs at once (the same job Wanted runs, stored in
   `acquisition_jobs`, never twice at a time for one track; its own service first, then its
   [fallbacks](#download-fallbacks)): **downloaded**;
3. else **failed**, with the chain's note. The track goes on Wanted (`failed`, or
   `preparing` while the chain retries a passing failure); retries go on as usual there,
   and one that succeeds later marks the track downloaded in its list.

Files land where every acquisition lands (`data/audio/<source>/`); they count towards
`audio_cache_max_bytes` like the rest of the cache.

**Lists.** Each link is one list, named after the source (a chart's "NAME — CURATOR", an
album's "Artist - Album"); getting the same link again refreshes it (the source's current
tracks, done ones keep their state). `--name NAME` puts every link given into the list
shown as NAME, appending to it when it exists. `hub get --list` shows the lists;
`hub get --remove NAME` (a name, an id or a link) removes one from the player; its files
stay. Lists are stored (`download_lists`, `download_items`), so a list interrupted by a
stop continues when the hub starts again.

**On the player.** A **Downloads** folder (after History, shown once there is a list)
holds one playlist per list, newest first, with all of its tracks in source order, ready
or not; a track without audio yet loads like any other (stream on load, else Wanted).
Ids are stable (`hub/downloads/<id>`). A new or removed list is one hierarchy change; a
track that becomes ready refreshes its list (debounced content changes).

**Two modes.** With `hub run` running, `hub get` finds it through `data/hub.run.json`
(its bridge address and an admin token, readable by you only;
[bridge-api.md](bridge-api.md#admin-endpoints-hub-get)) and hands it the links: the hub
does the work and the players see tracks arrive. Ctrl-C only stops following. Otherwise
`hub get` runs the core itself, without the edge, until its lists are done (Ctrl-C stops
it; the lists continue at the next start).

```text
$ uv run hub get https://www.beatport.com/chart/futurising-music-lisandro-mandrille-2026/906807
hub get: the hub is running (pid 4242); it does the work
"Futurising Music [Lisandro Mandrille] 2026 — Lisandro Mandrille": 12 tracks, 12 to get (Downloads/... on the player)
  [ 2/12] downloaded  Lisandro Mandrille - The Astral Touch (Extended Mix)  (beatportdl)
  [ 1/12] downloaded  Lisandro Mandrille - Astral Burst (Extended Mix)  (beatportdl)
  [ 3/12] failed      Ahmed Helmy, ... - Resurrection (Extended Mix): beatportdl: ...; ytmatch: no confident match (on Wanted)
  ...
"Futurising Music ...": 10 downloaded, 1 already had, 1 failed
  failed: Ahmed Helmy, ... - Resurrection (Extended Mix): ...
```

`--dry-run` lists each link's tracks and which are there already, without fetching any.
The exit code is 1 when a link could not be read or a track failed.

## Eager mode (off until verified on the SC LIVE 4)

`[resolvers.ytdlp] eager = true` lets a YouTube track play on its first load. When a
GetTrack finds no audio, the `ytdlp` resolver asks YouTube for the formats within
`eager_budget_s` (3 s; players cancel GetTrack after about 5 s), picks an AAC/M4A stream
whose exact size YouTube states, and starts filling the cache with it. GetTrack answers
with that size at once, and the HTTP download hands the player each byte as it arrives
(the pattern the SoundCloud EAAS source uses for slow media).

It is off by default because nobody has verified on the SC LIVE 4 how it behaves when a
download arrives at YouTube's speed instead of the LAN's, and because a fill that breaks
halfway breaks that load. Only streams that need no transcoding qualify. To try it, set
`eager = true`, load a YouTube track that is not cached yet, and watch the player and the
log.

## Configuration examples

Owned files only (the default):

```toml
[resolve]
order = ["local"]
```

YouTube only: YouTube tracks, and Spotify and Beatport tracks through their YouTube match:

```toml
[resolve]
order = ["local", "cache", "ytdlp", "ytmatch"]

[resolvers.ytdlp]
transcode_to = "m4a"

[resolvers.ytmatch]
min_confidence = 0.85         # stricter than the default 0.82
allow_unknown_duration = false
```

Beatport through your streaming plan (Beatport tracks, and Spotify tracks by ISRC),
YouTube for the rest:

```toml
[resolve]
order = ["local", "cache", "beatportdl", "ytdlp", "ytmatch"]

[resolvers.beatportdl]
quality = "high"              # the default: 256 kbps AAC, Professional plan; "medium" with Advanced
# match_isrc = true           # Spotify tracks through their ISRC's Beatport match

[resolvers.ytmatch]
providers = ["spotify", "beatport"]
```

A downloader of your own for Spotify tracks:

```toml
[resolve]
order = ["local", "cache", "command", "ytdlp", "ytmatch"]

[resolvers.command]
timeout_s = 900

[resolvers.command.commands]
spotify = ["/usr/local/bin/my-downloader", "--output", "{out_dir}", "--", "{web_url}"]
```

All the options, with their defaults, are in `config.example.toml`.

## Legal and terms of service

These are facts to check against your own situation, not legal advice.

- The hub removes no copy protection. It relies on tools you installed (yt-dlp,
  beatportdl, your `command`) and on accounts and subscriptions you hold, acquires only
  tracks you tried to load on your own player, and keeps the result in a cache on your
  own machine.
- **YouTube**: YouTube's Terms of Service allow downloading content only where YouTube
  offers a download option, or with prior permission from YouTube and, where applicable,
  the rights holders. yt-dlp is not an official YouTube tool.
- **Beatport**: beatportdl is not an official Beatport tool. It uses your account and your
  streaming plan, and gets only what the plan includes. What you may do with streamed
  tracks is set by Beatport's terms for that plan; buying the track in the Beatport store
  is the way to own a file.
- **Spotify**: the hub downloads nothing from Spotify. Spotify tracks become playable only
  through an owned file or a YouTube match. The optional web backend uses the web player's
  private API, which Spotify's developer terms do not cover.
