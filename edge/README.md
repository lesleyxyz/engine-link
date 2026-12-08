# hub-edge

The Engine-facing half of the hub: a Go process that speaks EAAS to Engine OS players
(UDP discovery 11224, gRPC 50010, HTTP 50020) with the `enginedj-eaas` server and answers
every library call from the Python core over the bridge API
([`docs/bridge-api.md`](../docs/bridge-api.md)).

```
player ──EAAS──▶ enginedj-eaas server ──library.Library──▶ backend ──bridge client──▶ core (/bridge/v1)
```

- `bridge/`: typed client for every bridge endpoint (bearer token, `X-Hub-Budget-Ms`
  = endpoint cap cut to end 500 ms before the player's deadline, HTTP timeout = budget
  + 250 ms, lenient JSON models, `/media` Range streams).
- `backend/`: the `library.Library`, plus `TrackLister` (one `/list` per GetTracks),
  `Searcher` (one `/search`), `FilterProvider` (one `/filters`), `LoadObserver`
  (`/loading`) and `Watcher` (the `/changes` long poll); wrapped in `WriteBack`
  (`HUB_EDGE_WRITE_BACK=1`) also `library.Writer` (`PUT /perf`, `PUT /analysis`), with
  `PerformanceData` serving what players wrote back (`writer.go`). Only the library
  identity, media sizes and tokens from the last GetTrack and thumbnails by artwork id are
  cached.
- `cmd/hub-edge/`: the process contract (environment, `HUB_EDGE_READY` line, shutdown).
- `internal/fakecore/`: an in-memory core serving the bridge API, for tests.

## Build and run

`enginedj-eaas` comes from [github.com/lesleyxyz/enginedj-eaas](https://github.com/lesleyxyz/enginedj-eaas)
through a `replace` directive pinned to a commit; `go` downloads it. To build against a
local checkout instead, run `go mod edit -replace enginedj-eaas=../../rea-enginedj-eaas`
here (and switch back before committing). The module needs Go 1.26; an older `go`
downloads that toolchain by itself.

```sh
cd edge
go build -o hub-edge.exe ./cmd/hub-edge
go test ./...
```

The core starts it; by hand (against a running core):

```sh
HUB_BRIDGE_URL=http://127.0.0.1:53817 HUB_BRIDGE_TOKEN=... HUB_EDGE_ID=<uuid> \
HUB_EDGE_NAME="Hub" HUB_EDGE_PORTS=0,0,-1 HUB_EDGE_BIND=127.0.0.1 ./hub-edge.exe
```

Environment: see the process contract in the bridge doc. `HUB_EDGE_PORTS` is
`grpc,http,discovery`: `0` = any free port, `-1` = no discovery, an empty field keeps the
default. `HUB_EDGE_LOG_LEVEL` (`debug`, `info`, `warn`, `error`) is an extension.
`HUB_EDGE_CAPS_MS` (`search=3000,filters=3000,list=4000`) sets the budgets the edge sends
for those endpoints; the core derives it from its deadlines.

Change events: a burst of `HierarchyChanged` from the core reaches players as at most one
per second, and each is followed 0.7 s later by a `ContentChanged` for every list (an
empty set: "refresh the list on screen"), because the SC LIVE 4 sometimes leaves the list
on screen empty after a tree reload. `GetSearchFilters` never fails: a failed `/filters`
answers empty lists.

Once serving it prints one line to stdout, `HUB_EDGE_READY {"grpc":…,"http":…,"discovery":…}`
(discovery `-1` when off or when its port could not be bound), and logs to stderr. It stops
gracefully on SIGTERM, Ctrl-C, Ctrl-Break and stdin EOF (stdin is watched only when it is a
pipe). On Windows `Popen.terminate()` is not graceful: close stdin, or start the edge with
`CREATE_NEW_PROCESS_GROUP` and send `CTRL_BREAK_EVENT`. Exit codes: 0 after a graceful stop,
1 on a fatal error, 2 for an invalid environment.

Do not run it on the default ports while Engine DJ or `eaas-probe` serves on the same
computer: the discovery socket is shared (`SO_REUSEADDR`), so players would see both.

## Behaviour worth knowing

- **GetTrack**: `Track` asks `/track` with `purpose: get_track` only when the server calls
  it for a player's GetTrack; no audio → `library.ErrNotFound` → "Could not locate track".
  The GetTrack file check uses the size from that answer (no `/media` request).
- **Media**: only `C:/hub/<token>.<mp3|m4a|flac|wav|aiff|ogg>` (token `[A-Za-z0-9_-]{8,64}`)
  is accepted; anything else is 403 without reaching the core. A download opens
  `GET /media/<token>` at once (so an unknown token is a clean 404), reads sequentially,
  starts a new Range request after a Seek, and resumes an interrupted stream from the
  current byte (3 attempts). A read that waits 60 s for the core fails.
- **Artwork**: rows with `artwork_b64` are served inline and remembered by `artwork_id`;
  other rows are fetched with `/artwork/<id>` once (32 MiB LRU, misses remembered), and
  one player request spends at most 1.5 s on such fetches.
- **Search filters**: the core's key indexes are rendered as Engine DJ does, Camelot names
  in Camelot order ("" for unknown first); BPMs as integers in numeric order, an unknown
  BPM contributing nothing (as Engine DJ 5.1.0 does).
- **Changes**: `since=0` first (learns the seq), then long polls. A lower seq (core
  restart) and a seq leaving 0 (where changes cannot be listed) each send players one
  hierarchy change. Errors back off from 250 ms to 10 s.
- **Compat**: unknown keys are sent blank (not Engine DJ's "8B"); a player's new event
  stream replaces its stale one after a network drop; `FixPlayerFilters` lets players' key
  filters (sent back as Camelot names) work and hides the "No Bpm" entry. Key filter values
  always reach the core as decimal key indexes (`-1` for unknown).
