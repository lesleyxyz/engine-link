# EAAS protocol notes (superseded, kept as history)

> **Superseded.** The protocol reference is now the reverse-engineering findings of
> enginedj-eaas, `H:/Repos/rea-enginedj-eaas/re/findings/` (next to this repository as
> `../rea-enginedj-eaas/re/findings/`), and its `docs/PROTOCOL.md`. These notes were written
> for the Python EAAS edge (`hub/eaas/`), which hub-edge (Go, `edge/`) replaced. That edge,
> its Phase 0 tooling (`scripts/phase0/`, `docs/phase0-runbook.md`), the reference fixtures
> and the `[eaas]` knobs only it read were retired on 2026-10-25 and archived in
> `.archive/python-eaas-edge-2026-10-25.zip`. Paths, tests and config knobs named below may
> no longer exist. Do not update this file; record new findings in enginedj-eaas.

The original notes follow unchanged.

---

Every protocol fact the hub relies on, where it comes from, what hardware has confirmed it,
and which knob in `hub/config.py` controls it. Nothing here has been observed on an SC Live 4
yet: every item is **unverified on the SC Live 4** until Phase 0 (see
[docs/phase0-runbook.md](phase0-runbook.md)). When Phase 0 answers an item, replace its
"SC Live 4" line with the Engine OS version and the fixture that proves it
(`tests/fixtures/<version>/...#frame`).

Phase 0 status: the reference server builds from the pinned commit
(`scripts/phase0/build_reference_server.sh` / `.ps1`) and its software-only baseline is
recorded (step 0 of the runbook); everything that needs the Live 4 (runbook steps 1 to 8) is
pending. Hub behaviour that waits on a Phase 0 answer sits behind a config knob, named under
each fact and in the questions table (§11).

## Sources

Citations read `<short name> <path>:<lines>`; the commit is fixed here.

| Short name | Repository @ commit | What it is | Hardware evidence |
| --- | --- | --- | --- |
| research | `coffeegrind123/denon-prime4plus-research@43b0938f2e03efad0663dfd1c7aa4e1b0aad76dd` | Prime 4+ research notes; `docs/10-eaas-source-protocol.md` is the EAAS write-up | Prime 4+ (JC11S), Engine OS 4.3.4 (`docs/01-target.md:8-10`) |
| soundcloud | `coffeegrind123/denon-prime4plus-soundcloud-eaas@747acc8636ed9a02a818c858abaeac8b2011785a` | A third-party EAAS source (Go, patched go-stagelinq) | Verified on a Prime 4+, Engine OS 4.3.4 (`docs/device-verification.md:3`) |
| go-stagelinq | `icedream/go-stagelinq@c6b1b11eafb3aec578a2df7ba033d77c6e79efbd` | Discovery framing, beacon, generated protos | StagelinQ "practically tested with the Denon Prime 4" (`README.md:19`); EAAS parts are verified through soundcloud, which vendors this commit |
| andyscuff | `andyscuff/DenonDJ-Eaas-Server@e4a334ee8634ab04fb78b36021357f7507ab888e` | The Phase 0 baseline server (Go); depends on go-stagelinq `v1.0.1-0.20260329133159-0e3f7410a295` | README claims "Prime 4+, SC6000 etc" (`README.md:3`); no verification log |
| icedream-server | `icedream/denondj-eaas-server@b4dfaa43ce7c65407d956fab3042eb8cd57645d0` | Maintained fork of the above plus `docs/EAAS.md` and a client (`cmd/storage-discover`) | none stated |
| chrisle | `chrisle/StageLinq@83f6723a003800c57501e530e27799c45811e07a` | TypeScript port of go-stagelinq's EAAS module | none stated |
| baseline | this repo, `tests/fixtures/reference-server/andyscuff-e4a334e/` | andyscuff built with go1.26.1 and queried by `scripts/phase0/reference_baseline.py` on Windows 11 over loopback (no Engine involved), recorded 2026-10-24; every gRPC file parses with our protos (`tests/test_wire_golden.py`) and matches the manifest's call log, and the discovery reply carries andyscuff's hard-coded token (`tests/test_fixture_files.py`) | none: software only |
| brief | `SC Live 4 Discovery Hub — Build Brief.md` | Claims the brief makes without a primary source in reach | MimicDJ (`MiguelDuval/MimicDJ`) returned "Repository not found" on 2026-10-24 (`hub/eaas/proto/PROVENANCE.md`), so its claims could not be checked |

Status words used below: **HW** = seen on hardware by the source named; **reference** = what
reference code does, with no hardware statement about that detail; **local** = seen in the
baseline run on this machine; **inference** = my reading, to be confirmed.

## 1. Discovery (UDP 11224)

### The go-stagelinq vector, annotated

Request, 6 bytes: `45 41 41 53 01 00` ("EAAS", then `01 00`).

Reply, 137 bytes (go-stagelinq `eaas/messages_test.go:26-58`; committed as
`tests/fixtures/reference/discovery/go_stagelinq_vector.json`):

```text
off  bytes                                            field
  0  45 41 41 53                                      magic "EAAS"
  4  01 01                                            01 01 = reply (the request has 01 00)
  6  79 9b 2d ab f7 c7 43 63 b4 9c 59 e1 91 16 89 9e  token, 16 bytes
 22  00 00 00 24                                      hostname length: 36 bytes (uint32 BE)
 26  00 69 00 63 00 65 ... 00 72 00 6b                "icedream-framework", UTF-16BE, 18 chars
 62  00 00 00 1c                                      URL length: 28 bytes
 66  67 72 70 63 3a 2f 2f 31 39 32 ... 30 31 30       "grpc://192.168.188.120:50010", UTF-8
 94  00 00 00 20                                      software version length: 32 bytes
 98  00 33 00 2e 00 34 00 2e ... 00 32 00 30          "3.4.0.f6b3dc2c20", UTF-16BE, 16 chars
130  01                                               protocol byte
131  00 00 00 02                                      extra length: 2 bytes
135  00 5f                                            "_", UTF-16BE
137  end
```

The version string has the shape of an Engine DJ Desktop build ("3.4.0" plus a commit hash),
so the vector is probably a reply captured from Desktop 3.4.0 (**inference**; upstream does
not say where it came from).

### D1. Request datagram

`45 41 41 53 01 00`, exactly 6 bytes.

- Source: go-stagelinq `eaas/messages.go:39-42`, `eaas/messages_test.go:19-25`; research
  `docs/10-eaas-source-protocol.md:5-9`.
- Hardware: **HW** Prime 4+, Engine OS 4.3.4 (soundcloud `docs/device-verification.md:7-8`).
- SC Live 4: unverified. Unknown: destination (limited `255.255.255.255` or subnet
  broadcast) and source port.
- Hub: `hub/eaas/constants.py:10` `DISCOVERY_REQUEST`; fixed, no knob.

### D2. Reply framing

Magic `EAAS 01 01`, 16-byte token, hostname (UTF-16BE), URL (UTF-8), software version
(UTF-16BE), one protocol byte, extra (UTF-16BE). Every string is prefixed with its encoded
**byte** length as a big-endian uint32; no BOM, no NUL terminator.

- Source: go-stagelinq `eaas/messages.go:87-110`, `internal/messages/network_string.go:16-26`
  (length = `len(converted)` after encoding, `binary.BigEndian`); research
  `docs/10-eaas-source-protocol.md:11-21`.
- Hardware: **HW** Prime 4+ 4.3.4: soundcloud uses this encoder unchanged (its
  `third_party/go-stagelinq` is c6b1b11 plus a source-address patch, `THIRD_PARTY.md:5-13`).
- SC Live 4: unverified.
- Hub: `hub/eaas/discovery.py` `encode_reply`/`decode_reply`; the tests pin the vector byte
  for byte (`tests/test_discovery.py`, `tests/test_fixture_files.py`).

### D3. Protocol byte and extra string

The byte after the version is `0x01` and the extra string is `"_"` in every known reply.
Upstream does not know what they mean: "there is an extra 0x01 here which idk what to do
with" and "is this really a string?" (go-stagelinq `eaas/messages.go:76-81`); the beacon
always sends `Extra: "_"` (`eaas/beacon.go:137`).

- Hardware: **HW** accepted by a Prime 4+ 4.3.4 (soundcloud).
- Counter-example: chrisle writes neither the byte nor the extra string, and its URL has no
  `grpc://` scheme (`eaas/messages.ts:47-96`, `eaas/beacon.ts:130`); its parser ignores
  anything after the version (`eaas/messages.ts:105-177`). Not hardware-verified.
- SC Live 4: unverified.
- Hub: `encode_reply(protocol=1, extra="_")` defaults; no knob.

### D4. Token

16 bytes. go-stagelinq draws a random one per start unless configured
(`eaas/beacon.go:186-192`); andyscuff and soundcloud hard-code theirs (andyscuff
`cmd/storage/main.go:28-31`, soundcloud `main.go:121-124`, ASCII "SC-EAAS-kusopask").
go-stagelinq's client treats two replies as the same device when the tokens match
(`eaas/device.go:15-18`), so a stable token is what makes a restarted source look the same.

- Hardware: **HW** fixed tokens work on Prime 4+ 4.3.4 (soundcloud); whether Engine keys its
  source list by token is **inference**.
- SC Live 4: unverified.
- Hub: generated once and persisted (brief, "Discovery"); no config knob.

### D5. Hostname, URL and software version

- Hostname: andyscuff sends `os.Hostname()` (`cmd/storage/main.go:39-47,143`); soundcloud
  sends its display string "SoundCloud · <profile>" (`main.go:62-64,127`), and the Prime 4+
  source list showed "SOUNDCLOUD · <PROFILE>" (`docs/device-verification.md:58-62`). It also
  uses that string as `Library.title` (`source.go:151`), so it is still open which of the two
  the picker shows.
- URL: `grpc://<IPv4>:50010` (research `docs/10-eaas-source-protocol.md:23-27`;
  go-stagelinq `eaas/beacon.go:73-82`). **HW**.
- Software version: "1.0.0" (andyscuff `cmd/storage/main.go:23`), "0.2.7" (soundcloud
  `main.go:26`), "3.4.0.f6b3dc2c20" (vector). Engine does not appear to check it.
- SC Live 4: unverified.
- Hub: `server.display_name` (`hub/config.py:34`) is the hostname field and the library
  title; `eaas.software_version` (`hub/config.py:102`); the URL uses `server.bind_ip`
  (`hub/config.py:33`).

### D6. Socket: bind, reuse options, unicast reply

- Bind `0.0.0.0:11224` (UDP4) and answer each request with one datagram **unicast to the
  request's source address and port** (go-stagelinq `eaas/beacon.go:149,200-206`; chrisle
  `eaas/beacon.ts:176-185` does the same).
- Reuse options: the research and soundcloud docs say `SO_REUSEPORT` (research
  `docs/10-eaas-source-protocol.md:43`; soundcloud `docs/architecture.md:41-42`,
  `README.md:61`), but the code they run sets **`SO_REUSEADDR`, `SO_BROADCAST` and
  `SO_DONTROUTE`** (go-stagelinq `internal/socket/sockopts_nonwindows.go:11-21`,
  `sockopts_windows.go:8-13`), despite the function name `SetSocketControlForReusePort`. On
  Linux, `SO_REUSEADDR` already lets several UDP sockets share the port for broadcasts.
  `SO_DONTROUTE` keeps replies on directly attached networks: one more reason the hub must
  sit on the Live 4's subnet.
- The beacon reads at most 8 bytes per datagram and only checks the first 6
  (`eaas/beacon.go:54`, `eaas/messages.go:29-37`).
- Hardware: **HW** unicast replies work on Prime 4+ 4.3.4 (soundcloud). On the player itself
  Engine already shares UDP 11224 (research `docs/10-eaas-source-protocol.md:43`), so Engine
  binds that port too.
- SC Live 4: unverified (reply mode, request source port).
- Hub: `eaas.discovery_reply` = `"unicast"` (default) or `"broadcast"` (`hub/config.py:103`);
  `hub/eaas/discovery.py` sets `SO_REUSEADDR`, `SO_REUSEPORT` where available and
  `SO_BROADCAST`, but not `SO_DONTROUTE`. Which address the socket binds: D7.

### D7. Advertised address, IfIndex and IP_PKTINFO

- go-stagelinq on Linux enables `IP_PKTINFO` reception (`FlagInterface`) and advertises the
  **first** address of the interface the request arrived on (`eaas/beacon.go:86-97,216-229`).
  On Windows it cannot read control messages and advertises the first local address whose
  subnet contains the requester (`eaas/beacon.go:98-127,217-218`). The reply goes out with the
  same `IfIndex` (`eaas/beacon.go:143-149`).
- soundcloud adds `SourceHost` (sets `ControlMessage.Src`, i.e. `IP_PKTINFO` `ipi_spec_dst`)
  and `GRPCHost`, so a source on a secondary alias replies from and advertises that alias
  (soundcloud `third_party/go-stagelinq/eaas/beacon.go:150-155`, `main.go:130-131`,
  `THIRD_PARTY.md:12-13`).
- Hardware: **HW** on a Prime 4+ 4.3.4 the alias layout only worked with the reply sourced
  from the alias and listeners bound to it; an alias on `lo` showed in the picker but failed
  (research `docs/10-eaas-source-protocol.md:38-45`; soundcloud
  `docs/device-verification.md:30-32`).
- SC Live 4: unverified.
- Hub: `server.bind_ip` (`hub/config.py:33`) is the advertised address and the gRPC and HTTP
  listeners bind it, but **the discovery socket stays on `0.0.0.0:11224` on Linux and
  macOS**: there a UDP socket bound to a unicast address does not receive broadcasts
  (`hub/eaas/discovery.py` `choose_bind_host`; `_after_bind` warns when someone binds it
  elsewhere). Linux sources each reply from `bind_ip` with `IP_PKTINFO` (`ipi_spec_dst`, as
  the soundcloud patch does) on the interface the request arrived on. macOS has no such path
  in the hub, so its replies leave from the address the routing table picks (logged once).
  Only on Windows, which has no `sendmsg` but delivers broadcasts to a socket bound to an
  interface address, does the discovery socket bind `bind_ip` itself. When `bind_ip` is not
  an address of the host (NAT, published Docker ports), every platform falls back to the
  routing table and logs it. No config knob for the listen address
  (`DiscoveryResponder(listen_host="0.0.0.0")`).

### D8. Scan interval and request target

Unknown for Engine. Community clients scan every 2 s (soundcloud `cmd/discover/main.go:22`),
recommend 5 s (go-stagelinq `eaas/discoverer.go:68`) or default to 10 s (chrisle
`eaas/types.ts:62-63`); go-stagelinq's client sends to every interface's broadcast address
from a random port (`eaas/discoverer.go:110-134,199`). soundcloud's advice when the tile does
not appear, "reopen the Source screen or restart `engine.service`" (`README.md:125-126`),
suggests Engine scans when the Source screen opens (**inference**).

- SC Live 4: unverified; the extractor reports `request_interval_s` per label in
  `tests/fixtures/<version>/manifest.json`.
- Hub: no knob (the responder only answers).

### D9. Docker networking: the references disagree

- soundcloud: "Publishing UDP 11224 and TCP 50010/50020 through Docker worked; host-network
  UDP was blocked by the development host's firewall" (`docs/device-verification.md:14-15`,
  again at `:134-135`); its `compose.yaml:7-8` publishes the ports. research repeats it:
  publishing "is more reliable than host networking on systems that filter inbound UDP"
  (`docs/10-eaas-source-protocol.md:29-31`). **HW** Prime 4+ 4.3.4.
- andyscuff: "`network_mode: host` is required, not optional — EAAS device discovery is a UDP
  broadcast on port 11224, which a container on the default bridge network never receives
  regardless of published ports" (`README.md:78-80`, `docker-compose.example.yml:4-13`,
  `Dockerfile:18-20`). No verification log.
- brief: host networking, citing the Engine DJ community thread.
- Reading (**inference**): Docker's port publishing DNATs traffic addressed to the host
  itself, which a broadcast datagram is not, so a published port should only see unicast
  requests. Both can be true if Engine sometimes unicasts (for example to a source it already
  knows) or if the firewall differed. Phase 0 settles it: look at the destination address of
  Engine's requests (D1).
- Hub: deployment only; the runbook tests whichever mode you deploy.

## 2. Ports

### P1. gRPC 50010, HTTP 50020 = gRPC + 10, both fixed

- Source: go-stagelinq `eaas/beacon_configuration.go:5-9`; chrisle derives the HTTP port the
  same way (`eaas/messages.ts:165`, `eaas/types.ts:15-18`); research
  `docs/10-eaas-source-protocol.md:47-52`.
- Hardware: **HW** Prime 4+ 4.3.4: advertising gRPC 50110 put the source in the picker but
  activation failed with "No connection"; 50110/50120 failed again in the alias test
  (research `docs/10-eaas-source-protocol.md:47-52`; soundcloud
  `docs/device-verification.md:31-32`). Engine also follows the gRPC-to-HTTP relationship
  for downloads (research `:50-52`).
- SC Live 4: unverified.
- Hub: `hub/eaas/constants.py:5-7`; deliberately not configurable (`hub/config.py:39`).

## 3. gRPC transport

### G1. Plaintext HTTP/2, two services

`networktrust.v1.NetworkTrustService/CreateTrust` and eleven
`enginelibrary.v1.EngineLibraryService` RPCs (research `docs/10-eaas-source-protocol.md:95-111`;
`hub/eaas/proto/proto/*.proto`). No TLS. **HW** Prime 4+ 4.3.4. SC Live 4: unverified.
Hub: `hub/eaas/grpc_server.py`; RPCs this build does not know are recorded and answered
UNIMPLEMENTED.

### G2. Streaming descriptors and the single-response rule

- Engine 4.3.4's embedded descriptors declare `EventStream`, `GetTracks` and `SearchTracks`
  server-streaming; stock go-stagelinq declares them unary (go-stagelinq
  `eaas/proto/enginelibrary/service.proto:159,163,172`; soundcloud `THIRD_PARTY.md:9-11`,
  `docs/device-verification.md:136-137`). andyscuff runs the unary form (its go-stagelinq
  `0e3f741` has the same three unary lines).
- "Multiple gRPC responses confused Engine; the source sends one populated response"
  (soundcloud `docs/device-verification.md:138-139`; research
  `docs/10-eaas-source-protocol.md:113-115`). **HW** Prime 4+ 4.3.4.
- On the wire a unary response and a server-streaming response with exactly one message are
  identical (HEADERS, one length-prefixed DATA message, trailers), which is why andyscuff's
  unary handlers can work (**inference**). The extractor's `streams/*.json` record
  `proto_server_streaming` next to the number of messages actually sent.
- Empty lists: icedream's client calls `GetTracks` unary and notes "BUG - empty playlist
  causes EOF" (icedream-server `cmd/storage-discover/main.go:123`): a real server then sent
  **zero** messages (**inference**). soundcloud always sends one, possibly empty, message
  (`source.go:603-609`; `SearchTracks` under 2 characters, `source.go:491-494`).
- SC Live 4: unverified.
- Hub: `GetTracks` and `SearchTracks` always send exactly one message
  (`hub/eaas/grpc_server.py` `_get_tracks`, `_search_tracks`). Our vendored protos use the
  streaming form (`hub/eaas/proto/PROVENANCE.md`).

### G3. Message size

Both reference servers raise grpc-go's send limit to 32 MiB for artwork-heavy lists
(andyscuff `cmd/storage/main.go:107`; soundcloud `main.go:80`); "Large feed responses
exceeded practical client limits", hence artwork on the first 50 rows only (soundcloud
`docs/device-verification.md:142-143`). Engine's receive limit is unknown. SC Live 4:
unverified. Hub: `eaas.max_message_bytes` (`hub/config.py:119`), `browse.artwork_rows`
(`hub/config.py:74`).

### G4. Deadlines

- Engine may cancel `GetTrack` after roughly five seconds (research
  `docs/10-eaas-source-protocol.md:78-79`; soundcloud `docs/device-verification.md:38-42`).
  **HW** Prime 4+ 4.3.4. Whether Engine sends a `grpc-timeout` header or just resets the
  stream is unknown.
- Other RPCs: no reference measures them; the brief budgets about 2.5 s for fan-out RPCs.
- SC Live 4: unverified. The extractor's `streams/*.json` carry `grpc_timeout`,
  `rst_streams` (error code 8 = CANCEL) and timings.
- Hub: `eaas.gettrack_budget_ms` 4000 and `eaas.resolve_budget_ms` 1000
  (`hub/config.py:108-109`), `search.deadline_ms` 2500 (`:43`), `browse.deadline_ms` 2500
  (`:61`); a backstop answers when the core overruns (`hub/eaas/grpc_server.py`).

## 4. RPCs

Fields are from `hub/eaas/proto/proto/enginelibrary/service.proto` (requests and responses)
and `library.proto` (shared messages). "Prime 4+ log" refers to the request log research
published from Engine OS 4.3.4 (`docs/07-evidence.md:78-85`).

| RPC | Request fields | Response fields |
| --- | --- | --- |
| CreateTrust | `ed25519_pk`, `wireguard_port`, `device_name` | oneof `granted` / `denied` / `busy{reason}` |
| GetLibraries | none | `libraries[] {id, title, logo}` |
| GetLibrary | `library_id` | `playlists[]` = `PlaylistMetadata {id, title, track_count, playlists[], list_type}` |
| GetTracks (stream) | `library_id`, `playlist_id`, `page_size`, `sort[] {field, direction}`, `list_type`, `filters[] {field, value[]}` | `tracks[]` = `ListTrack {metadata, preview_artwork}` |
| SearchTracks (stream) | `library_id`, `query`, `query_fields[]`, `filters[]`, `page_size`, `sort[]` | `tracks[]` |
| GetSearchFilters | `library_id`, `query`, `query_fields[]` | `search_filters {genres[], artists[], albums[], bpms[], keys[]}` of `{value}` |
| GetTrack | `library_id`, `track_id` | `blob {url {url, file_size}}`, `performance_data`, `metadata` |
| EventStream (stream) | `library_id`, `device_id` | `event[]` (oneof hierarchy / playlists content / track metadata / performance data changed, plus `library_id`, `device_id`) |
| PutEvents | `library_id`, `events[]` | `latest_event_processed` (uint64) |
| GetHistorySessions | `library_id` | `sessions[]` |
| GetHistoryPlayedTracks | `library_id`, `session_id` | `tracks[]` |
| GetCredentials | `library_id`, `provider_type` | `credentials {access_token}`, `provider {type, id}` |

### R1. CreateTrust

- Engine 4.3.4 sent every field empty: `CreateTrust device="" key="" wireguard_port=0`
  (Prime 4+ log, `docs/07-evidence.md:82`). **HW**. icedream-server documents the request as
  "UUID of the device" plus its name and says the gRPC status is always 0
  (`docs/EAAS.md:7-16`).
- All references grant unconditionally (andyscuff
  `cmd/storage/network_trust_service_server.go:19-26`; soundcloud `main.go:154-162`; research
  `docs/10-eaas-source-protocol.md:110-111`). **HW** (soundcloud).
- SC Live 4: unverified.
- Hub: grants; answers `denied` to clients outside `server.allow_clients`
  (`hub/config.py:36`).

### R2. GetLibraries

- soundcloud: one library, `logo` = `LIBRARY_LOGO_UNSPECIFIED` (`source.go:148-160`).
  andyscuff: `{id: "cubi-music-library", title: "Cubi Music"}`, no logo
  (`cmd/storage/engine_library_service_server.go:23-24,46-53`; baseline fixture
  `grpc/baseline_002_GetLibraries_response_01.json`).
- The Prime 4+ log shows CreateTrust, GetLibrary and GetTracks but no GetLibraries
  (`docs/07-evidence.md:82-84`), although soundcloud logs it (`source.go:149`): either Engine
  skipped it there or the excerpt omits it.
- SC Live 4: unverified (is it called, and when?).
- Hub: one library from `server.library_id` / `server.display_name` (`hub/config.py:34,38`),
  logo unspecified (`hub/eaas/wire.py` `library_to_wire`).

### R3. GetLibrary

- Engine 4.3.4 sent `library_id` empty (Prime 4+ log, `docs/07-evidence.md:83`). **HW**.
- "The player renders top-level entries from `GetLibrary` directly. An extra single
  'library root' node makes selection less useful" (research
  `docs/10-eaas-source-protocol.md:132-134`); soundcloud returns the root's children
  (`source.go:162-170`) and NOT_FOUND for another library id (`:164-166`). andyscuff returns
  Recently Added plus one node per genre, every node `LIST_TYPE_PLAY` with `track_count` set
  (`cmd/storage/library.go:419-432`; baseline `grpc/baseline_003_GetLibrary_response_01.json`).
- SC Live 4: unverified (caching, re-calls on navigation).
- Hub: the materialized tree (Search History, Wanted, History, one folder per provider); order from
  `browse.provider_order` (`hub/config.py:71-73`); `LIST_TYPE_SMART` only for smart nodes
  (`hub/eaas/wire.py` `_playlist`).

### R4. GetTracks

- Engine 4.3.4's first call after activation had no playlist id (`GetTracks playlist=""`,
  Prime 4+ log `docs/07-evidence.md:84`): a root/"all tracks" view. andyscuff answers it with
  no rows (`engine_library_service_server.go:220`); soundcloud likewise (`source.go:256-257`).
  **HW**.
- `page_size`: andyscuff honours it and defaults to 25 (`engine_library_service_server.go:167-170`);
  its notes claim "Engine OS clients paginate" (andyscuff `CLAUDE.md:70-72`, no evidence
  given). soundcloud ignores it and returned up to 200 rows; a 200-entry feed loaded without
  error (`source.go:239-252`; `docs/device-verification.md:73-75`). **HW** for the 200 rows.
  The `limit=200` in the Prime 4+ log is soundcloud's own cap (`source.go:239-250`), not a
  `page_size` Engine sent, so no reference records what Engine puts there. There is no offset
  field, so how Engine pages is open.
- `filters` without a playlist id drive the browse-column drill-down: AND across fields, OR
  within a field (andyscuff `engine_library_service_server.go:198-256`).
- andyscuff NFC-normalizes `playlist_id` before the lookup (`:160-165`); see U2.
- SC Live 4: unverified (question 12).
- Hub: one response. The edge passes `page_size` to the core as given, or `None` when it is
  unset or 0 (`hub/eaas/grpc_server.py` `_page_size`, `CoreAPI.list_tracks`).
  `browse.honor_page_size` (default **off**, `hub/config.py:66-68`) decides whether the list
  is cut to it; either way a list holds at most `browse.max_tracks_per_list` (500) rows, bigger
  playlists split into numbered parts (`browse.split_large_playlists`), and only the first
  `browse.artwork_rows` carry artwork (`hub/config.py:62-75`). The default follows soundcloud,
  the hardware-tested source; if Engine really pages through `page_size`, turn it on.

### R5. SearchTracks

- No `playlist_id` in the request, so a search covers the whole library unless `filters`
  narrow it (proto, `service.proto:141-149`; **inference**).
- andyscuff: query of at least 2 characters, `page_size` capped at 50 (default 50), matches
  title, artist, album, genre and file name (`engine_library_service_server.go:262-312`).
  soundcloud: one empty response below 2 characters, `page_size` default 50, max 100
  (`source.go:490-516`).
- SC Live 4: unverified (query_fields, debounce, filters, paging; question 11).
- Hub: one response under `search.deadline_ms`; queries shorter than
  `search.min_query_chars` get an empty one. `page_size` reaches `CoreAPI.search` the same way
  as for GetTracks; `search.honor_page_size` (default **on**, `hub/config.py:49-51`) caps the
  merged results at it, never above `search.max_results` (60), and with it off only
  `search.max_results` applies (`hub/config.py:43-51`). The default mirrors both references,
  which cap search results at `page_size`.

### R6. GetSearchFilters (browse columns)

- andyscuff: "the Genre/Artist/Album/etc. browse columns on the hardware — those columns are
  driven entirely by GetSearchFilters, not derived from the Playlists tree", and the query
  narrows them (`engine_library_service_server.go:66-69,94-97`); it fills genres, artists
  and albums only (`:112-118`). soundcloud fills genres and artists (`source.go:439-467`).
- SC Live 4: unverified (when it is called; whether bpms and keys appear).
- Hub: genres, artists, albums, bpms and keys from `core.search_filters`
  (`hub/eaas/grpc_server.py` `_get_search_filters`).

### R7. GetTrack

- Response shape that loads and plays: `blob.url` (see B1), exact non-zero `file_size`, and
  `performance_data.main_cue` with `position` and `initial_position` = -1 (soundcloud
  `docs/device-verification.md:127-133`, `source.go:518-548`; andyscuff
  `engine_library_service_server.go:121-152`, `library.go:22`). **HW** Prime 4+ 4.3.4. Both
  copy `metadata.bpm` into `performance_data.bpm` when known.
- Errors: andyscuff NOT_FOUND "track not found" (`:151`); soundcloud NOT_FOUND for an
  unknown track and UNAVAILABLE when the stream cannot be prepared (`source.go:520-528`).
  What Engine shows for each status is unknown.
- SC Live 4: unverified.
- Hub: `hub/eaas/wire.py` `get_track_response`. An id the hub never allocated is NOT_FOUND.
  A known track without audio fails with **`eaas.gettrack_miss_status`**, a config knob
  pending Phase 0 (question 8; `NOT_FOUND` default, `UNAVAILABLE`, `FAILED_PRECONDITION`,
  `PERMISSION_DENIED`, `INTERNAL`; `hub/config.py:110-113`), after the core adds it to
  Wanted. The same status answers when the core overruns `eaas.gettrack_budget_ms`: failing
  inside Engine's ~5 s is better than answering late (`hub/eaas/grpc_server.py`
  `_get_track`). The default is a guess until the runbook's step 7.3 photographs each value.

### R8. EventStream

- soundcloud returns at once without a message (`source.go:577-579`) and saw no error on the
  Prime 4+. andyscuff, unary, sends one empty `EventStreamResponse` and ends
  (`engine_library_service_server.go:26-31`; baseline
  `grpc/baseline_016_EventStream_response_01.json`). Nobody pushes events.
- Events defined in `events.proto:9-33`: `playlist_hierarchy_changed`,
  `playlists_content_changed {playlist_id[]}`, `track_metadata_changed`,
  `track_performance_data_changed`.
- SC Live 4: unverified (is it called, does Engine hold it open or reconnect in a loop).
- Hub: **`eaas.event_stream_mode`**, a config knob pending Phase 0 (question 10;
  `hub/config.py:114-116`): `close` (default) ends the stream at once like soundcloud,
  `hold` keeps it open without messages until the client leaves or the hub stops, `push`
  holds it and sends `playlist_hierarchy_changed` / `playlists_content_changed` events from
  the core's change feed, for example when late search results land
  (`hub/eaas/grpc_server.py` `_event_stream`, `wire.event_stream_response`). Which one
  Engine wants, and whether it reacts to pushed events at all, is unknown.

### R9. PutEvents

- Both references answer an empty `PutEventsResponse` (andyscuff
  `engine_library_service_server.go:258-260`; soundcloud `source.go:573-575`). What Engine
  sends, and whether `latest_event_processed` matters, is unknown.
- SC Live 4: unverified.
- Hub: hub-edge's `library.Writer` forwards each write to the core (`PUT /perf`, `PUT
  /analysis`), which keeps it per track and served audio with Engine DJ's replacement rules
  and the last writes as received (`hub/core/performance.py`, bridge-api.md "Write-back").

### R10. GetHistorySessions, GetHistoryPlayedTracks

Empty in both references (andyscuff `engine_library_service_server.go:38-44`; soundcloud
`source.go:565-571`) and in the hub. SC Live 4: unverified.

### R11. GetCredentials

- andyscuff calls `panic("unimplemented")` (`engine_library_service_server.go:33-36`); grpc-go
  does not recover handler panics, so **the whole server process dies** (**local**: the
  baseline run ends with `panic: unimplemented`, recorded in
  `tests/fixtures/reference-server/andyscuff-e4a334e/manifest.json`). soundcloud answers an
  empty response (`source.go:581-583`).
- So if the Go server dies during Phase 0, Engine called GetCredentials.
- SC Live 4: unverified.
- Hub: empty response (`hub/eaas/wire.py` `get_credentials_response`).

## 5. IDs

### I1. Every id is a proto string

`Library.id`, `PlaylistMetadata.id`, `TrackMetadata.id`, `GetTracksRequest.playlist_id`,
`GetTrackRequest.track_id` are `string` (`library.proto:76-80,111-117,175-195`;
`service.proto:96-121`). andyscuff uses decimal integers for tracks and `"genre-<name>"`,
`"artist-<genre>-<artist>"` strings for nodes (`library.go:352`, andyscuff `CLAUDE.md`
"Gotchas"); soundcloud uses SoundCloud's numeric ids and owner-qualified
`"sc-playlist:<owner>/<permalink>"` (`source.go:234-237`; research
`docs/10-eaas-source-protocol.md:177-179`). **HW** for soundcloud's ids.

- SC Live 4: unverified (does Engine echo ids byte for byte; length and character limits;
  what Engine DJ Desktop uses).
- Hub: `hub/core/ids.py` allocates stable string wire ids; incoming ids are NFC-normalized
  (`hub/eaas/grpc_server.py` `_nfc`).

## 6. TrackMetadata

`id`(1), `title`(3), `artist`(4), `album`(5), `bpm`(6, double), `key`(7, string),
`rating`(8, uint32), `year`(9, uint32), `genre`(10), `comment`(11), `label`(12),
`length_seconds`(13, uint32), `composer`(14), `remixer`(15), `date_added`(16, Timestamp)
(`library.proto:175-195`). All `optional`, so Engine can tell unset from zero.

- Displayed on hardware: artwork, title, artist and duration in a list
  (soundcloud `docs/device-verification.md:73-74`, `docs/testing.md:75-78`). **HW**.
- Unknown: which other fields become list columns, the `key` notation (Camelot, musical,
  Engine's own index?), the `rating` scale, whether `bpm` decimals show.
- andyscuff fills title, artist, album, genre, bpm, year, label, comment, composer, remixer,
  length and `date_added` (file mtime, or *now* when missing) (`library.go:351-397`);
  soundcloud fills title, artist, length, genre, comment, `date_added`, and puts the ISRC in
  `label` (`source.go:410-437`).
- SC Live 4: unverified.
- Hub: `hub/eaas/wire.py` `track_metadata` sets a field only when it has a value (bpm only
  when > 0); `display.tag_field`, `display.tag_format`, `display.key_format`
  (`hub/config.py:83-85`).

## 7. Artwork

- `ListTrack.preview_artwork` is raw image bytes; there is no URL field (research
  `docs/10-eaas-source-protocol.md:136-145`; andyscuff `CLAUDE.md:52-53`). **HW**.
- soundcloud sends ~200 px JPEG thumbnails (`stream.go:815-823`, the `-t200x200` variant) on
  the first 50 rows only (`source.go:385-408,603-605`; `docs/device-verification.md:91-92`).
  **HW** Prime 4+ 4.3.4: "displayed artwork".
- andyscuff sends each file's full embedded picture on every row, unscaled
  (`engine_library_service_server.go:176-179,211-214,303-306`; baseline
  `grpc/baseline_007_GetTracks_response_01.json` carries a JPEG verbatim).
- `GetTrackResponse` has no artwork field.
- SC Live 4: unverified (formats beyond JPEG, size limits, artwork in search results).
- Hub: `browse.artwork_rows` 50, `browse.artwork_budget_ms` 800 (`hub/config.py:74-75`);
  thumbnails about 200 px (brief).

## 8. Track loading

### B1. TrackBlobUrl.url

A Windows-style logical path in angle brackets that ends in the real media extension:
`<C:\SoundCloud\<id>.m4a>`. "Engine rejected blob paths ending in a numeric ID with
`eassapi: Invalid Track format`" (soundcloud `docs/device-verification.md:127-129`; research
`docs/10-eaas-source-protocol.md:160-161`; andyscuff `CLAUDE.md:75-77`). **HW** Prime 4+
4.3.4. andyscuff maps a Linux path to `<C:\srv\music\...\x.flac>` (`library.go:406-409`;
baseline `grpc/baseline_011_GetTrack_response_01.json`).

- SC Live 4: unverified (question 25).
- Hub: `eaas.blob_url_template` = `<C:\hub\{token}.{ext}>` (`hub/config.py:104-106`).
  **The path must end in the canonical extension** of the audio, not the file's own suffix:
  `{ext}` is one of `mp3`, `m4a`, `flac`, `wav`, `aiff`, `ogg` (`hub/resolve/base.py`
  `SUFFIX_TO_EXT`), so a `.mp4` file is advertised as `.m4a` and an `.aif` file as `.aiff`.
  `/download` serves a token only under the extension of its AudioSource, and only those six
  (`hub/eaas/http_server.py` `_BLOB_NAME_RE`, `_serve`); any other suffix in a template or a
  resolver's path makes the download 404. The token is 8 to 64 characters of
  `[A-Za-z0-9_-]`. Whether Engine accepts `.aiff`, and `.m4a` for an MP4 file, the way it
  accepted soundcloud's `.m4a`, is unverified.

### B1b. Raw .aac is not served

The brief's "M4A/AAC" means AAC in an MP4 container. A raw `.aac` file is an ADTS stream,
not an MP4 container, so advertising it as `.m4a` / `audio/mp4` would misdescribe it.

- Source: soundcloud's `.m4a` is an MP4 container: it concatenates the fMP4 init segment
  (`#EXT-X-MAP`, `stream.go:771`) and fragments of SoundCloud's AAC HLS stream
  (`stream.go:400-410`, extension from `ToExt`, `third_party/soundcloak/lib/sc/track.go:111-120`),
  and that played on the Prime 4+ (**HW**). andyscuff scans `.flac`, `.mp3`, `.aiff`,
  `.wav` and `.m4a` only (`cmd/storage/library.go:60`). No reference serves raw ADTS; that
  Engine would reject it, under any name, is **inference**.
- SC Live 4: unverified (whether Engine plays a raw `.aac` at all).
- Hub: `SUFFIX_TO_EXT` deliberately has no `.aac` (`hub/resolve/base.py`), so the Local
  scanner skips such files (`hub/providers/local/scanner.py`), the command resolver ignores
  them and the yt-dlp resolver refuses raw ADTS downloads (`hub/resolve/ytdlp.py`
  `engine_audio_ext`). They have to be remuxed into M4A before the hub can serve them.

### B2. The /download request

Engine sends the path back to HTTP 50020 as `GET /download/<path>` with `Range: bytes=0-1023`
(soundcloud `docs/device-verification.md:106-111`). That document prints the path decoded;
soundcloud's own test sends it percent-encoded (`docs/testing.md:59-61`) and its handler
unescapes it (`stream.go:59-67`); icedream-server: "Normally URL-encoded"
(`docs/EAAS.md:47`); andyscuff routes `/download/{path}` with encoded paths
(`cmd/storage/http.go:32-48,84-86`). Whether Engine sends the path raw or percent-encoded,
in the path or in a query string, is **unknown**; the document also does not say whether the
logged request came from Engine or from a test client.

- SC Live 4: unverified (path vs query, encoding, request sequence, parallel ranges).
- Hub: `/download/{path}` and `/download?…` both accepted, up to three percent-decoding
  passes, the token only ever used as a database key (`hub/eaas/http_server.py`
  `parse_blob_path`, `by_query`).

### B3. HTTP responses

`206 Partial Content` with `Content-Length: 1024`, `Content-Range: bytes 0-1023/4064344`,
`Content-Type: audio/mp4`, `Accept-Ranges: bytes` (soundcloud
`docs/device-verification.md:113-121`); "Content-type does not seem to matter as it can be
set to application/octet-stream" (icedream-server `docs/EAAS.md:55-56`). The research notes
list HEAD, GET, Range, 206, Content-Length, Content-Range and Accept-Ranges as required
(`docs/10-eaas-source-protocol.md:163-171`).

- HEAD: andyscuff's route accepts GET only (`cmd/storage/http.go:86`); **local**: `HEAD
  /download/...` answers `405 Method Not Allowed`. If andyscuff's server plays on hardware as
  its README says, Engine does not depend on HEAD (**inference**).
- SC Live 4: unverified.
- Hub: HEAD and GET, single ranges with 206, 416 with `bytes */size`
  (`hub/eaas/http_server.py`).

### B4. file_size

`uint32`; 0 is rejected ("A zero `TrackBlobUrl.file_size` is not accepted", soundcloud
`docs/device-verification.md:130-131`); it must be the exact size (both references stat
the file or the materialized cache). andyscuff returns 0 when `stat` fails, which Engine
would reject (`library.go:411-417`). The brief adds a hard cap of 250,000,000 bytes per
file, attributed to MimicDJ (could not be checked, see Sources).

- Engine downloads the whole file before playback (brief); research logged
  `processGetTrack`, `/download`, then OfflineAnalyzer (soundcloud
  `docs/device-verification.md:44-46`).
- SC Live 4: unverified (cap, size mismatch handling).
- Hub: `eaas.max_file_size` 250,000,000 (`hub/config.py:107`; `MAX_FILE_SIZE` in
  `hub/resolve/base.py`, applied by the Local scanner, the resolver chain and the audio
  cache). `TrackBlobInfo` refuses an empty URL and a size outside 1..0xFFFFFFFF
  (`hub/core/models.py:227-234`), and `wire.get_track_response` raises rather than send
  such a blob. `/download` never sends a body that differs from the promised size: a source
  that changes mid-transfer aborts the connection (`hub/eaas/http_server.py`).

### B5. Slow sources

Return the exact size from `GetTrack` quickly, then let `/download` wait for the cache fill
(research `docs/10-eaas-source-protocol.md:81-91`; soundcloud
`docs/device-verification.md:38-42`). **HW**. Hub: resolver chain under
`eaas.resolve_budget_ms` (`hub/config.py:109`).

## 9. Strings

### U1. Valid UTF-8 only

"Strings must be valid UTF-8 before protobuf marshaling" (research
`docs/10-eaas-source-protocol.md:114-115`); "One public feed contained invalid UTF-8. All
external strings are normalized before protobuf marshaling" (soundcloud
`docs/device-verification.md:140-141`, `docs/testing.md:88-91`). **HW**. Proto3 parsers reject
invalid UTF-8 in string fields, which the extractor reports as a decode error.
Hub: `hub/core/text.py:20-41` `sanitize` (lone surrogates become U+FFFD, control characters
spaces, then NFC).

### U2. NFC

andyscuff NFC-normalizes genre/artist/album folder names when building ids and normalizes
the incoming `playlist_id` again, because "folder names on disk and IDs round-tripped from
the Engine OS client can differ in Unicode normalization form" (andyscuff
`library.go:170,186,242`, `engine_library_service_server.go:160-165`, `CLAUDE.md:54-56`).
**local**: a `GetTracks` with the NFD form of an id returns the NFC node's tracks
(`grpc/baseline_007_GetTracks_response_01.json`). Whether Engine itself changes the
normalization of ids or typed queries is unknown. Hub: NFC on display strings
(`hub/core/text.py`) and on incoming ids and queries (`hub/eaas/grpc_server.py` `_nfc`).

## 10. Network placement

- Same layer-2 subnet: discovery is a broadcast (andyscuff `README.md:78-80`), and replies
  use `SO_DONTROUTE` (D6). No guest Wi-Fi or client isolation (brief).
- On the player, Engine listens on TCP 50010 at its LAN address and `127.0.0.1` (research
  `docs/10-eaas-source-protocol.md:35-36`): only relevant to a source running on a player.
- The Live 4 has no Ethernet jack; owners use a USB-Ethernet dongle (brief). Engine OS does not
  support WPA3-only networks (brief, from MimicDJ; unchecked).
- Hub: `server.bind_ip`, `server.allow_clients` (`hub/config.py:33-36`).

## 11. Questions Phase 0 must answer

"Captures" means the files `scripts/phase0/extract_fixtures.py` writes under
`tests/fixtures/<version>/` (schemas in `tests/fixtures/README.md`).

| # | Question | Current assumption | Knob or code | How to answer it from the captures |
| --- | --- | --- | --- | --- |
| 1 | Discovery reply framing: string length prefixes | uint32 BE byte lengths, UTF-16BE except the URL (D2) | `hub/eaas/discovery.py` `encode_reply` | `discovery/*_reply.json` of Engine DJ Desktop (if on the LAN) and of the reference server: no `decode_error`, `decoded` sane |
| 2 | The protocol byte's value | `0x01`, extra `"_"` (D3) | `encode_reply(protocol=1, extra="_")` | `decoded.protocol` / `decoded.extra` of Desktop's reply |
| 3 | Unicast or broadcast reply | unicast to the request's source (D6) | `eaas.discovery_reply` | `dst` of the replies Engine accepts; `manifest.json` `discovery.icmp_errors` quoting a reply means nothing listened at that port any more; if the hub never appears with unicast, retry with `broadcast` |
| 4 | How often Engine scans; where the request goes | unknown (D8) | none | `manifest.json` `discovery.request_interval_s` (per host) for `source_discovery` and `idle_2min`; `discovery.request_targets` (limited or subnet broadcast, unicast) and `discovery.senders` (fixed or ephemeral source port) |
| 5 | Which name the picker shows | `server.display_name` for both hostname and library title (D5) | `server.display_name` | with the Go server the two differ (host name vs "Cubi Music"): photograph the picker |
| 6 | TrackBlobUrl to `/download`: path or query, encoding | percent-encoded path (B2) | `eaas.blob_url_template`; `hub/eaas/http_server.py` | `http/*.json` `request.target` in `track_load` |
| 7 | Does Engine send HEAD first; what ranges | GET with `Range: bytes=0-1023`, then the rest (B2, B3) | `hub/eaas/http_server.py` | order, methods and `Range` headers of `http/*.json` in `track_load` |
| 8 | What Engine shows for a failed GetTrack; cleanest status | NOT_FOUND (a guess) | `eaas.gettrack_miss_status` | `track_load_failed`: `streams/*GetTrack.json` `grpc_status`, plus a photo of the screen for each status value (runbook step 7.3) |
| 9 | Engine's deadline for GetTrack and others | cancel after ~5 s (G4) | `eaas.gettrack_budget_ms`, `search.deadline_ms`, `browse.deadline_ms` | `streams/*.json` `grpc_timeout`, `rst_streams` (error 8 = CANCEL), `timing_ms` |
| 10 | Does Engine re-call GetLibrary/GetTracks on every navigation or cache them; is EventStream needed | re-calls; EventStream closed at once | `eaas.event_stream_mode`, cache TTLs | count `streams/*GetLibrary*`/`*GetTracks*` per label (open, back, reopen); `streams/*EventStream*`: called? reopened in `idle_2min`? |
| 11 | SearchTracks request shape: scope, filters, paging, keystrokes | whole library, `page_size` honoured (R5) | `search.honor_page_size` (on), `search.max_results`, `search.min_query_chars` | `grpc/*SearchTracks_request*.json` (`query`, `query_fields`, `filters`, `page_size`, `sort`); one call per keystroke? |
| 12 | GetTracks paging and `page_size` | no paging; `page_size` ignored for browse (R4) | `browse.honor_page_size` (off), `browse.max_tracks_per_list` | `grpc/*GetTracks_request*.json` `page_size`; scroll the 30-track album and a 200+ track Desktop playlist: any second call, and does a list longer than `page_size` show in full? |
| 13 | Wire types of ids | strings (I1) | `hub/core/ids.py` | request `track_id`/`playlist_id` echo ours byte for byte; Desktop's ids |
| 14 | Wire types and format of BPM and key | `bpm` double, `key` string in a format to find (§6) | `display.key_format` | Desktop `GetTracks`/`GetTrack` responses: `metadata.key`, `metadata.bpm` |
| 15 | Which TrackMetadata fields Engine shows in list columns | title, artist, duration, artwork (§6) | `display.tag_field` | load the column-probe file (runbook) and photograph the list; compare with the response's fields |
| 16 | Is GetLibraries called, with which library id later | yes (R2) | `server.library_id` | `streams/*.json` in `open_source`; `library_id` in later requests |
| 17 | CreateTrust request contents | all empty (R1) | `server.allow_clients` | `grpc/*CreateTrust_request*.json` |
| 18 | GetSearchFilters: when, and which facets fill columns | genres, artists, albums (R6) | `core.search_filters` | streams during browse-column use; photo of the columns |
| 19 | PutEvents payloads | unknown (R9) | `core.record_engine_event` | `grpc/*PutEvents_request*.json` (or `grpc-undecoded/`) |
| 20 | Is GetCredentials called | no (R11) | `wire.get_credentials_response` | a `GetCredentials` stream; the Go server dying with `panic: unimplemented` |
| 21 | Empty playlist: zero or one message | one empty message (G2) | `hub/eaas/grpc_server.py` | Desktop capture of an empty playlist: `streams/*.json` `messages.response` |
| 22 | Unicode normalization of ids and queries | Engine may change it (U2) | `_nfc` in `hub/eaas/grpc_server.py` | search typed with accents on the Live 4: compare `query` bytes with NFC |
| 23 | Docker: published ports or host network | host network (D9) | deployment | where Engine's request is addressed (D1); does the container see it |
| 24 | Proto drift | none | `hub/eaas/proto/proto/*.proto` | any `grpc-undecoded/` file or `unknown_fields` key fails `tests/test_fixture_files.py` |
| 25 | Which blob path extensions Engine accepts | the canonical six; `.aiff` for `.aif`, `.m4a` for `.mp4`; no raw `.aac` (B1, B1b) | `eaas.blob_url_template`, `SUFFIX_TO_EXT` in `hub/resolve/base.py` | `hub_track_load` with Local `.aif`, `.mp4` and `.m4a` files (runbook step 7.4): `streams/*GetTrack.json` OK, then `http/*.json` downloads, and a photo of any "Invalid Track format" |
