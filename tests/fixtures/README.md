# Test fixtures

Provider test data (`audio/`, `beatport/`, `spotify/`, `youtube/`, ...) documents itself.
The protocol fixtures of the retired Python EAAS edge (`reference/`, `reference-server/`)
were archived in `.archive/python-eaas-edge-2026-10-25.zip` on 2026-10-25; the protocol
reference is now `../rea-enginedj-eaas/re/findings/`, and hub-edge is tested in `edge/`.

## `bridge/`

Example answers of the edge <-> core bridge (docs/bridge-api.md).

`bridge/*.json` are real answers of the Python bridge (`tests/test_bridge.py`'s world: a Local
library of the committed tones plus scripted Beatport and YouTube providers), one per
endpoint shape: `info`, `playlists`, `list` (the collection, `{"id": ""}`), `search`
(`"Shine On"`), `filters`, `track_hit` / `track_miss` (`/track` with `purpose: "get_track"`)
and `changes`. `tests/test_bridge.py` validates them against the bridge's models and checks
that they still have the shape of live answers. Numbers, tokens and the library UUID are
from one run; only their form is meaningful. Artwork ids are `"<number>-<image digest>"`
until the core has made the thumbnail and `"<number>-<image digest>-<version>"` after (rows
carrying `artwork_b64` always have the second form); `""` means no cover.
