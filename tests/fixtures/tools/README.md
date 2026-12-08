# Tool installer fixtures

`checksums/` holds the checksum files the projects publish next to the assets pinned in
`hub/tools/catalog.py`, downloaded unchanged on 2026-10-25:

- `deno-<target>.zip.sha256sum`: from
  `https://github.com/denoland/deno/releases/download/v2.9.8/`. The Windows file is
  PowerShell `Get-FileHash` output (CRLF, upper-case hash, a CI build path); the others are
  `sha256sum` output.
- `btbn-autobuild-2026-09-30-13-08.checksums.sha256`: `checksums.sha256` from
  `https://github.com/BtbN/FFmpeg-Builds/releases/download/autobuild-2026-09-30-13-08/`.

`tests/test_tools.py` checks that `parse_checksums` reads every format and that each pinned
SHA-256 in the catalogue is the published one. beatportdl publishes no checksums.

The fake archives the tests download (a raw binary, a `.zip`, a `.tar.xz`, and malicious
ones) are built in the tests themselves, so nothing executable is committed here.
