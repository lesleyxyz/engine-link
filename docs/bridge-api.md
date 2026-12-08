# Edge ↔ core bridge API (v1)

The hub runs as two processes:

- **`hub-edge` (Go)**: speaks EAAS to the players, built on `enginedj-eaas`'s `server`
  package (discovery, gRPC, HTTP, paging, events, Engine DJ semantics). Its only backend is
  a `library.Library` adapter that calls the Python core over this API.
- **Python core** (`hub run`): providers, federated search, stable IDs, caches, Wanted and
  the download layer. It serves this API on loopback and starts and supervises `hub-edge`.

Everything here is JSON over HTTP/1.1 on `127.0.0.1`, except `/media`, which returns
audio bytes.

## Process contract

`hub run` binds the bridge to `127.0.0.1:<ephemeral>` and starts `hub-edge` with these
environment variables:

| Variable | Meaning |
| --- | --- |
| `HUB_BRIDGE_URL` | e.g. `http://127.0.0.1:53817` |
| `HUB_BRIDGE_TOKEN` | random secret; the edge sends it as `Authorization: Bearer <token>` on every call; the core answers 401 without it |
| `HUB_EDGE_NAME` | announced host name (`server.display_name`) |
| `HUB_EDGE_ID` | announced source UUID, stable across restarts (persisted by the core) |
| `HUB_EDGE_VERSION` | announced software version |
| `HUB_EDGE_BIND` | IP to serve on (`server.bind_ip`), empty = every LAN interface |
| `HUB_EDGE_ALLOW` | comma-separated CIDRs (`server.allow_clients`), empty = the edge default |
| `HUB_EDGE_PORTS` | `grpc,http,discovery` overrides for tests only, e.g. `0,0,-1` |
| `HUB_EDGE_LOG` | `json` or `text` |
| `HUB_EDGE_WRITE_BACK` | `1` (`[edge] write_back`, the default) or `0`: with `1` the edge is a `library.Writer` and serves stored performance data ([Write-back](#write-back)) |
| `HUB_EDGE_CAPS_MS` | the budgets the edge sends, e.g. `search=3000,filters=3000,list=4000`: the core's `search.deadline_ms` / `browse.deadline_ms` plus room for the rows (0.5 s, 1.5 s for lists); endpoints left out keep the edge's 4 s default |

The edge logs to stderr (the core forwards it into its own log), exits non-zero on a
fatal error, and on SIGTERM / Ctrl-Break / stdin EOF shuts down gracefully. The core
restarts it with backoff. When it is ready, the edge prints exactly one line
`HUB_EDGE_READY {"grpc":50010,"http":50020,"discovery":11224}` to stdout.

## Identity mapping

- **Track ids**: Engine's `"<n> <uuid>"`, where `<n>` is the core's stable wire id (a
  decimal integer, allocated once and never reused) and `<uuid>` is `GET /info`'s
  `library_uuid`. The bridge only ever exchanges `number`.
- **Playlist ids**: decimal strings (the core's node wire ids). There are no smartlists.
  The collection is `""` / `"0"`.
- **Key**: Engine's key index, 0–23 in Camelot-wheel order (0 = 8B, 1 = 8A, 2 = 9B, 3 = 9A,
  … 22 = 7B, 23 = 7A), or -1 for unknown: `index = ((camelot_number - 8) mod 12) * 2 +
  (1 if minor else 0)`.
- **Rating**: 0–100 (20 per star).
- **Media path**: `C:/hub/<token>.<ext>` (forward slashes, like Engine DJ). The edge
  announces it as `<C:/hub/<token>.<ext>>`; a player requests it back under
  `/download/`; the edge's `OpenMedia` checks the form and opens `/media/<token>`.
  `<token>` matches `^[A-Za-z0-9_-]{8,64}$`, and `<ext>` is one of mp3 m4a flac wav aiff ogg.

## Deadlines

Every request from the edge carries `X-Hub-Budget-Ms`: the time the edge can still wait
(the player's gRPC deadline minus a safety margin, capped per call; player streams carry
no deadline, so `/search`, `/list` and `/filters` get the caps of `HUB_EDGE_CAPS_MS`). The
core answers within it, from cache or with partial results. It never answers 5xx for a
slow provider; it answers what it has. The edge's HTTP client timeout is the budget plus
250 ms.

The budget is a ceiling, never a reason to wait longer: the core waits for providers at
most its own `search.deadline_ms` / `browse.deadline_ms`, and less when the budget is
shorter.

- A request the edge drops (a player cancelled its stream, for instance the previous
  keystroke's search) cancels the handler. `/search` then stops; `/track`, `/loading` and
  a `/list` whose provider call is under way finish in the background.
- `/filters` never fails: errors and overruns answer empty lists (an error would make the
  player show the whole search as one). Its backstop fires at the budget itself. The edge
  answers `GetSearchFilters` with empty lists whatever `/filters` does.
- A list answered empty because its provider is still fetching (or by the backstop) is
  announced on `/changes` as a `content` change once it has tracks, so a player showing
  it fetches it again.

## Models

```json
// BridgeTrack
{
  "number": 4182,
  "title": "Shine On (Extended Mix)",
  "artist": "Artist A, Artist B",
  "album": "Shine On EP",
  "genre": "Melodic House & Techno",
  "comment": "[BP] ← BP",
  "label": "Anjunadeep",
  "composer": "",
  "remixer": "",
  "filename": "",
  "key": 1,
  "rating": 0,
  "year": 2025,
  "length": 412,
  "bpm": 122.0,
  "date_added": "2026-10-24T18:01:02Z",
  "artwork_b64": "/9j/4AAQ...",
  "artwork_id": "a91c03",
  "media": {"path": "C:/hub/Qm9ZxP0d1A2b3C4d5E6f7g.flac", "size": 41234567}
}
```

- Strings are display-ready (provider tag, mix and display rules already applied) and
  valid UTF-8. Missing strings are `""`; missing numbers are `0`, except `bpm` (`null` when
  unknown) and `key` (`-1`).
- `artwork_b64`: a JPEG thumbnail inline, present only on the first `artwork_rows` rows of
  a list or search; otherwise `null`, and the edge may call `/artwork/<artwork_id>`. That
  answers `404` when the track has no usable image (the edge remembers the miss for a
  while) and `503` with `Retry-After` and `"code": "not_ready"` while the thumbnail is
  still being fetched: the edge must not remember that as a miss (it forgets it within
  5 s). The core starts the fetches of a list's first `artwork_rows` rows as soon as its
  results are merged (late search and browse results too) and, once thumbnails a list was
  served without have landed, sends one (debounced) `content` change for that list; the
  rows the player then reads carry them inline, under new `artwork_id`s.
- `media`: present only in `/track` answers with `purpose: "get_track"` when audio is
  available; `null` everywhere else.

```json
// BridgePlaylist
{"id": "17", "title": "Search History", "children": [ ...BridgePlaylist ]}
```

## Endpoints

All paths start with `/bridge/v1`. Errors: `400` (malformed), `401` (token), `404`
(unknown track or token), `500` (core bug; the edge maps it to `ABORTED` and logs it).

| Method and path | Request | Response | Used by |
| --- | --- | --- | --- |
| `GET /info` | | `{"library_uuid", "name", "version"}` | `Library.Info` |
| `GET /playlists` | | `{"playlists": [BridgePlaylist]}`, in display order, never a single root | `Library.Playlists` |
| `POST /list` | `{"id": "17"}` (`""` = collection) | `{"tracks": [BridgeTrack]}` in list order | `TrackLister.ListTracks`; also `Tracks`/`PlaylistTracks` |
| `POST /search` | `{"text", "fields": ["title", ...], "filters": [{"column", "values": [...]}], "sorts": [{"column", "desc"}]}` | `{"tracks": [BridgeTrack]}` in display order | `Searcher.SearchTracks` |
| `POST /filters` | same as `/search` | `{"genres", "artists", "albums", "bpms", "keys"}` (keys as decimal key indexes, BPMs as rounded integers, as Engine DJ's filter values) | `FilterProvider.SearchFilters` |
| `POST /track` | `{"number": 4182, "purpose": "get_track" \| "lookup"}` | `{"track": BridgeTrack}`; 404 if the number is unknown | `Library.Track` |
| `POST /loading` | `{"number": 4182, "peer": "192.168.1.246:51234"}` | `204` | `LoadObserver.TrackLoading` |
| `PUT /perf/<n>` | a PerformanceWrite ([Write-back](#write-back)) | `{"audio_id", "version", "complete", "applied"}`; 404 unknown number or write-back off | `Writer.UpdatePerformanceData` |
| `PUT /analysis/<n>` | `{"token", "peer", "bpm": 132.0, "key": 3}` | `{"audio_id", "version", "committed", "changed"}`; 404 as above | `Writer.UpdateTrackAnalysis` |
| `GET /perf/<n>?token=<t>` | | `{"performance": BridgePerformance \| null}` | `Library.PerformanceData` (re-reads after a write) |
| `GET /media/<token>` | optional `Range: bytes=a-b` | `200`/`206` audio with `Content-Length` and `Content-Range`; `404` unknown token | `OpenMedia` reader |
| `GET /artwork/<artwork_id>` | | `200 image/jpeg`; `404` there is none; `503` with `Retry-After` and `{"error", "code": "not_ready"}` while it is still being made | `Library.Artwork` |
| `GET /changes?since=<seq>` | long poll, up to 25 s | `{"seq": 912, "changes": [{"kind": "hierarchy" \| "content" \| "tracks", "playlist_ids": [...], "numbers": [...]}]}`; an empty list on timeout | `Watcher.Watch` |
| `GET /health` | | the core's health JSON | edge `/health` passthrough (optional) |

Column names in `/search`, `/filters` and sorts: `title artist album length key comment bpm
genre label year date_added filename rating composer remixer playlist_order`.

### `POST /track` with `purpose: "get_track"`

This is the GetTrack moment. The edge sets the purpose when `library.CallerFrom(ctx)`
reports method `GetTrack`. Within the budget the core asks its resolver chain for audio
(and the eager path, when enabled):

- **Audio available**: `track.media = {path, size}` with the exact size (> 0, ≤ 250,000,000).
  The edge returns the track and players then load it.
- **Stream on load** ([download-layer.md](download-layer.md#stream-on-load)): no audio
  yet, but a known length: `track.media` names an `.m4a` (AAC sources) or a `.wav` of
  fixed size at once, and `/media` streams it as it is produced (its padding, a `free`
  box or a `JUNK` chunk, trickles while the audio is acquired). The track is on Wanted
  until the stream is complete.
- **Hub tests**: the tracks of the "Hub tests" playlist (`hub test-m4a`) are the test files
  themselves, at their exact size.
- **No audio**: `track.media = null`. The core has already added the track to Wanted and
  queued acquisition. The edge returns `library.ErrNotFound`, so the player shows Engine
  DJ's own "Could not locate track".

Any other caller uses `purpose: "lookup"` (metadata only, never resolves).

A get_track answer with `media` also carries `"performance"`: what players wrote back
for exactly that audio (a BridgePerformance, or `null`), so the edge's `PerformanceData`
for the same GetTrack needs no second call. It never fails the answer: a lookup that
fails or takes over 0.5 s answers `null`.

### `GET /media/<token>`

The edge's `MediaFile` is an `io.ReadSeekCloser` over this endpoint. `Size()` is the size
from `/track`; reads map to sequential `Range` requests, and each `Seek` starts a new one.
For an acquisition still in progress the core holds the response open and streams bytes
as they arrive (the final size is known up front). The edge hands a player's download
each piece as it arrives (it flushes after every write), and when the core aborts a
stream that cannot complete, the edge's resume attempt gets a 404 and the player's
connection is broken short of its `Content-Length`, never ended cleanly. A token is only ever a database key on
the core side; the edge never builds a filesystem path.

### `GET /changes`

Sequence numbers increase monotonically within one core process. `since=0` returns
immediately with the current `seq` and no changes. If the core restarted (its `seq` is
lower than the edge's), the edge sends players one hierarchy change and continues from the
new `seq`. Kinds map to `library.Change`: `hierarchy` → `HierarchyChanged`, `content` →
`ContentChanged{PlaylistIDs}` (`"0"` = the collection), `tracks` →
`TracksChanged{TrackIDs}`.

## Admin endpoints (`hub get`)

`hub get` hands whole lists to a running hub through four more endpoints under
`/bridge/v1/admin/`. The edge never calls them. They take their own bearer token, never
the edge's (and the edge's token is refused there, as the admin token is everywhere
else), and answer loopback clients only (`403` otherwise). `hub run` writes the token
and the bridge's address to `<data_dir>/hub.run.json` once the bridge listens and
removes the file when it stops (`hub/runfile.py`):

```json
{"pid": 1234, "url": "http://127.0.0.1:53817", "token": "...", "version": "...", "started_at": 1761400000.0}
```

The file is created readable by its owner only (mode 0600 where modes exist). `hub get`
reads it, checks that the bridge answers `GET /admin/get` with that token, and otherwise
runs the core itself (a file left by a hub that crashed is ignored).

| Method and path | Request | Response |
| --- | --- | --- |
| `GET /admin/get` | | `{"lists": [DownloadList]}`, newest first |
| `POST /admin/get` | `{"urls": ["https://..."], "name": "Friday" \| null, "dry_run": false}` | `{"lists": [DownloadList], "previews": [...], "errors": [{"url", "error"}], "seq": 41}`: the lists submitted (or, with `dry_run`, each link's tracks and which resolver already has each one); a link that could not be read is in `errors` |
| `GET /admin/get/<id>?since=<seq>&wait=<s>` | long poll, up to 25 s | `{"download": DownloadList, "events": [DownloadEvent], "seq": 57}`: the tracks of list `<id>` that finished after `since`; answers at once when there are some or nothing works on the list any more; `404` unknown list |
| `POST /admin/get/remove` | `{"name": "Friday"}` (a name, an id or a link) | `{"removed": DownloadList}`; `404` no such list |

`DownloadList` is `{"id", "name", "title", "sources", "created_at", "total", "pending",
"downloaded", "had", "failed", "running"}`; `DownloadEvent` is `{"seq", "list_id",
"position", "total", "ref", "label", "status": "downloaded" | "had" | "failed", "resolver",
"note"}`. The work itself is the core's `DownloadManager` (`hub/core/downloads.py`,
[download-layer.md](download-layer.md#hub-get-whole-lists)).

## Write-back

After loading a track without analysis, a player analyses it and writes back through
`PutEvents` (enginedj-eaas BACKEND-GUIDE section 4, PROTOCOL sections 11, 15 and 16.6). The
edge's `library.Writer` forwards each write; the core stores it (`hub/core/performance.py`,
migration `0005_performance.sql`) and serves it on the next load of that audio, on any
player, after restarts.

```json
// PerformanceWrite (PUT /perf/<n>): blobs as standard base64, exactly as received
{
  "token": "9ZxK8TDglFzU43iqiixRcQ",   // the media token that player's GetTrack got, if known
  "peer": "192.168.1.246:43088",
  "beat_grid_b64": "...", "overview_b64": "...", "overview_rgb_b64": "...",
  "quick_cues_b64": "...",              // Engine's 8-slot blob + main cue (the server re-encodes)
  "loops_b64": "...", "active_on_load_loops": 4,
  "decoded": {"sample_rate": 44100, "sample_count": 18170000, "grid_bpm": 132.0,
              "cues_set": 1, "loops_set": 1, "main_cue_manual": false}
}
// BridgePerformance (GET /perf/<n>, /track): null fields are not served
{"version": 7, "complete": true, "beat_grid_b64": "...", "overview_b64": "...",
 "overview_rgb_b64": "...", "quick_cues_b64": "...", "loops_b64": "...",
 "active_on_load_loops": 4, "bpm": 132.0, "key": 3}
```

- **Identity.** Positions are samples of one decode of one file, so the core keys every
  record by the track ref and the audio served (`audio_id`): `sha256:<hex>` for a file of
  the audio cache; `file:<digest>` (resolver, path, size, mtime) for other files such as
  owned Local files; `fill:<id>` for a stream whose stored file is not known yet. A
  stream-on-load M4A carries the stored original's AAC samples and edit list byte for byte,
  so when the stream completes its token is aliased to the `sha256` of the file the track
  is linked to (when that file is an M4A too) and the record written under it moves there:
  the first load and every later one share one record. A WAV stream (decoded) stays its
  own audio. The edge sends the token of the writing player's last GetTrack of that track;
  without one the core uses the newest token it handed out for the track.
- **Engine DJ's rules**: the beat grid and overview are replaced only when both are
  non-empty, the RGB overview when it is non-empty; quick cues (with the main cue), loops
  and the active-on-load mask are always rewritten. Blobs are stored as received, never
  re-encoded; the last 20 writes per track and audio are kept as received
  (`performance_writes`).
- **The provisional pair.** The first write after a load is a placeholder: a 120 BPM
  grid from sample 0 with empty waveforms (`00000000`), then a provisional tempo and key.
  A placeholder overview never replaces real analysis; a record that only ever had
  placeholders serves no grid or waveforms (the player analyses again); a tempo/key write
  is committed only when that audio's last grid write was real, else it waits (`pending`)
  and the next real grid write drops it.
- **BPM/key.** Committed values become the track's BPM and key on rows, list filters
  (Match), browse columns and `/track` answers, over every other source (a Beatport match,
  ReccoBeats, Spotify, the provider). A change refreshes the lists showing the track with
  one debounced `content` change; there is no `tracks` or performance change for a write:
  the edge's server tells the other players itself (echo rule).
- **PerformanceData** on a player's GetTrack never fails: on any doubt it is `nil` and the
  track loads unanalysed. The edge serves blobs only when they decode the way Engine
  checks them (8 cue slots, 8 loop slots, a grid with a real overview). For the server's
  re-reads after a write it returns an error when the core has nothing, so other players
  never receive an empty record that would wipe their cues.
- **Deadlines.** Writes are capped at 1.5 s inside the player's 5 s; a write the core
  misses (timeout, restart) is retried in the background (the newest per track wins) and
  the player is answered OK.
