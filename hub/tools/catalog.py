"""Pinned downloads of the external tools the hub runs: ffmpeg (and ffprobe), deno and
beatportdl for the resolvers, cloudflared for the party's tunnel.

Every asset is pinned by exact version, URL and SHA-256. The values were taken from the
GitHub release API on 2026-10-25 (the ``api_url`` of each tool) and checked three ways: the
API's own ``digest`` field where GitHub has one, a SHA-256 computed over the downloaded
file, and the project's published checksum file where there is one. beatportdl's release
predates GitHub's digests and publishes no checksums, so its pins were computed twice, over
the browser download and over the API asset endpoint, with the same result. cloudflared was
pinned on 2026-12-08 from GitHub's asset digests (the Windows build also downloaded and
hashed): its release notes list other SHA-256s for the macOS ``.tgz`` files, but GitHub's
digests are those of the files GitHub serves, which is what the installer checks.

- ffmpeg: BtbN/FFmpeg-Builds, the GPL static build of the n9.0 release branch from the
  month-end auto-build of September 2026. BtbN keeps the last build of each month for two
  years (README, "Release Retention Policy"); daily builds disappear after 14 days, so only
  a month-end tag is a durable pin. There are no macOS builds.
- deno: the official release zips. yt-dlp needs a JavaScript runtime to solve YouTube's
  challenges; node works too when it is already installed.
- beatportdl: the raw release executables. The tool has no version flag, and running it
  starts its interactive setup and login, so it gets no smoke check.
- cloudflared: Cloudflare's release builds, raw executables except on macOS (a ``.tgz``
  holding ``cloudflared``). Only ``hub run`` with a party tunnel needs it, never a resolver.

``[tools.<name>]`` may replace an entry's ``url``, ``sha256`` and ``version`` (see
``ToolOverride`` in ``manager.py``); the archive type follows the URL.
"""

from __future__ import annotations

import os
import platform as _platform
import re
import struct
import sys
from dataclasses import dataclass, field
from typing import Literal

ArchiveType = Literal["raw", "zip", "tar.xz", "tar.gz"]

# Platform keys: "<system>-<arch>".
WINDOWS_AMD64 = "windows-amd64"
LINUX_AMD64 = "linux-amd64"
LINUX_ARM64 = "linux-arm64"
DARWIN_AMD64 = "darwin-amd64"
DARWIN_ARM64 = "darwin-arm64"

_AMD64_MACHINES = frozenset({"x86_64", "amd64", "x64", "em64t"})
_ARM64_MACHINES = frozenset({"aarch64", "arm64", "arm64e", "armv8", "armv8l", "aarch64_be"})
# Windows on Arm runs x64 programs through its emulator, so the x64 builds serve it.
_FALLBACKS = {"windows-arm64": WINDOWS_AMD64}

VERSION_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{0,63}")
SHA256_RE = re.compile(r"[0-9a-f]{64}")


class ToolError(Exception):
    """A tool could not be found, downloaded, verified or installed."""


class UnsupportedPlatform(ToolError):
    """No pinned build exists for this machine."""


@dataclass(frozen=True)
class HostPlatform:
    """The machine the hub runs on: ``system`` is windows, linux, darwin (or what
    ``sys.platform`` says otherwise) and ``arch`` amd64, arm64 (or the raw machine name)."""

    system: str
    arch: str

    @property
    def key(self) -> str:
        return f"{self.system}-{self.arch}"

    @property
    def windows(self) -> bool:
        return self.system == "windows"

    def exe(self, name: str) -> str:
        """The executable's file name: ``ffmpeg.exe`` on Windows, ``ffmpeg`` elsewhere."""
        return f"{name}.exe" if self.windows else name


def detect_platform(
    *,
    sys_platform: str | None = None,
    machine: str | None = None,
    pointer_bits: int | None = None,
) -> HostPlatform:
    """This machine, from ``sys.platform`` and ``platform.machine()``.

    A 64-bit ARM kernel with a 32-bit user land (older Raspberry Pi OS images) reports
    ``aarch64`` but cannot run arm64 programs, so a 32-bit Python there counts as armv7.
    """
    sys_platform = sys.platform if sys_platform is None else sys_platform
    machine = (_platform.machine() if machine is None else machine).strip().lower()
    bits = struct.calcsize("P") * 8 if pointer_bits is None else pointer_bits
    if sys_platform.startswith(("win", "cygwin", "msys")):
        system = "windows"
    elif sys_platform.startswith("linux"):
        system = "linux"
    elif sys_platform == "darwin":
        system = "darwin"
    else:
        system = sys_platform
    if not machine and system == "windows":
        machine = os.environ.get("PROCESSOR_ARCHITECTURE", "").lower()
    if machine in _AMD64_MACHINES and bits == 64:
        arch = "amd64"
    elif machine in _ARM64_MACHINES and bits == 64:
        arch = "arm64"
    elif machine in _ARM64_MACHINES:
        arch = "armv7l"
    else:
        arch = machine or "unknown"
    return HostPlatform(system, arch)


@dataclass(frozen=True)
class Asset:
    """One downloadable build. ``members`` maps each executable's file name (``ffmpeg.exe``)
    to its path inside the archive; a raw asset is the executable itself."""

    url: str
    sha256: str
    archive: ArchiveType
    size: int | None = None
    members: dict[str, str] = field(default_factory=dict)
    extras: dict[str, str] = field(default_factory=dict)  # other files worth keeping
    checksum_url: str | None = None  # the project's published checksum file, if any


@dataclass(frozen=True)
class ToolSpec:
    """A tool's catalogue entry: the pinned version and one asset per platform."""

    name: str
    version: str
    executables: tuple[str, ...]  # base names; the first is the tool itself
    assets: dict[str, Asset]
    api_url: str  # where the pins came from
    pinned_on: str  # the date they were checked
    homepage: str
    smoke_args: tuple[str, ...] | None = None  # e.g. ("-version",); None: never run it
    smoke_expect: str | None = None  # text the smoke check's output must contain
    # Programs that do the tool's job just as well when on PATH (deno: node).
    alternatives: tuple[str, ...] = ()
    description: str = ""

    def asset_for(self, host: HostPlatform) -> Asset:
        """The asset for ``host``; ``UnsupportedPlatform`` with a clear message otherwise."""
        asset = self.assets.get(host.key) or self.assets.get(_FALLBACKS.get(host.key, ""))
        if asset is None:
            supported = ", ".join(sorted(self.assets))
            raise UnsupportedPlatform(
                f"no pinned {self.name} build for {host.key} (pinned: {supported});"
                f" install {self.name} yourself and set [tools.{self.name}] path"
            )
        return asset


def archive_type_for(url: str) -> ArchiveType:
    """The archive type a download URL implies (its path, query string ignored)."""
    path = url.split("?", 1)[0].split("#", 1)[0].lower()
    if path.endswith(".zip"):
        return "zip"
    if path.endswith((".tar.xz", ".txz")):
        return "tar.xz"
    if path.endswith((".tar.gz", ".tgz")):
        return "tar.gz"
    return "raw"


def version_key(version: str) -> tuple[int, ...] | None:
    """A sortable key for ``v1.0.7``, ``2.9.8`` or ``n9.0.2-17-g2a571b6068`` (ffmpeg's
    ``git describe``: the release, then the commits after it), None when unparsable."""
    match = re.match(r"^[vn]?(\d+(?:\.\d+)*)(?:-(\d+)(?:-g[0-9a-f]+)?)?$", version.strip())
    if match is None:
        return None
    parts = [int(p) for p in match.group(1).split(".")]
    while len(parts) < 4:
        parts.append(0)
    parts.append(int(match.group(2) or 0))
    return tuple(parts)


def is_newer(candidate: str, current: str) -> bool:
    """Whether ``candidate`` should replace ``current``: a higher version, or any other
    version when either cannot be compared (an explicit override names what it wants)."""
    if candidate == current:
        return False
    a, b = version_key(candidate), version_key(current)
    if a is None or b is None:
        return True
    return a > b


# --------------------------------------------------------------------------------------
# The catalogue (checked 2026-10-25)
# --------------------------------------------------------------------------------------

_FFMPEG_TAG = "autobuild-2026-09-30-13-08"
_FFMPEG_BUILD = "ffmpeg-n9.0.2-17-g2a571b6068"
_FFMPEG_BASE = f"https://github.com/BtbN/FFmpeg-Builds/releases/download/{_FFMPEG_TAG}"
_FFMPEG_CHECKSUMS = f"{_FFMPEG_BASE}/checksums.sha256"


def _ffmpeg_asset(variant: str, ext: str, sha256: str, size: int, windows: bool) -> Asset:
    top = f"{_FFMPEG_BUILD}-{variant}-gpl-9.0"
    suffix = ".exe" if windows else ""
    return Asset(
        url=f"{_FFMPEG_BASE}/{top}.{ext}",
        sha256=sha256,
        archive="zip" if ext == "zip" else "tar.xz",
        size=size,
        members={
            f"ffmpeg{suffix}": f"{top}/bin/ffmpeg{suffix}",
            f"ffprobe{suffix}": f"{top}/bin/ffprobe{suffix}",
        },
        extras={"LICENSE.txt": f"{top}/LICENSE.txt"},
        checksum_url=_FFMPEG_CHECKSUMS,
    )


FFMPEG = ToolSpec(
    name="ffmpeg",
    version="n9.0.2-17-g2a571b6068",
    executables=("ffmpeg", "ffprobe"),
    assets={
        WINDOWS_AMD64: _ffmpeg_asset(
            "win64",
            "zip",
            "a0e45723c72141975f51d8666302e614711745f3102b704ca3f82c897a58d278",
            194_034_585,
            windows=True,
        ),
        LINUX_AMD64: _ffmpeg_asset(
            "linux64",
            "tar.xz",
            "68ee646831adaae2495618346f3bba94ff207ff83bbd34d643e7004730d66269",
            151_017_172,
            windows=False,
        ),
        LINUX_ARM64: _ffmpeg_asset(
            "linuxarm64",
            "tar.xz",
            "91afcd7695d4bbbb9e0057aa10baaf9875ec4e1a97303f9059ec971336a2ab46",
            127_445_692,
            windows=False,
        ),
    },
    api_url=f"https://api.github.com/repos/BtbN/FFmpeg-Builds/releases/tags/{_FFMPEG_TAG}",
    pinned_on="2026-10-25",
    homepage="https://github.com/BtbN/FFmpeg-Builds",
    smoke_args=("-version",),
    smoke_expect="ffmpeg version",
    description="transcodes downloads Engine cannot play (yt-dlp, beatportdl medium-hls)",
)

_DENO_VERSION = "v2.9.8"
_DENO_BASE = f"https://github.com/denoland/deno/releases/download/{_DENO_VERSION}"


def _deno_asset(target: str, sha256: str, size: int, windows: bool) -> Asset:
    exe = "deno.exe" if windows else "deno"
    url = f"{_DENO_BASE}/deno-{target}.zip"
    return Asset(
        url=url,
        sha256=sha256,
        archive="zip",
        size=size,
        members={exe: exe},
        checksum_url=f"{url}.sha256sum",
    )


DENO = ToolSpec(
    name="deno",
    version=_DENO_VERSION,
    executables=("deno",),
    assets={
        WINDOWS_AMD64: _deno_asset(
            "x86_64-pc-windows-msvc",
            "cba84b26e0df5ae7f74fc66b86a95b866872a86292ebd84fa1e959927edd93bf",
            42_917_472,
            windows=True,
        ),
        LINUX_AMD64: _deno_asset(
            "x86_64-unknown-linux-gnu",
            "e890975bc2549807bbcc0b584ffafda72cc7c93349dd99c80483dd784f6c4609",
            41_963_064,
            windows=False,
        ),
        LINUX_ARM64: _deno_asset(
            "aarch64-unknown-linux-gnu",
            "d49596c20b9788cf8f5d8ddf644103d4bde56ed239753f0bdb92ba9361d51905",
            40_120_596,
            windows=False,
        ),
        DARWIN_AMD64: _deno_asset(
            "x86_64-apple-darwin",
            "4b2f5edd2639b7470f034238b321d7002d8dfb4726d8558f52c17afac370eb2c",
            42_797_031,
            windows=False,
        ),
        DARWIN_ARM64: _deno_asset(
            "aarch64-apple-darwin",
            "9f0bf660393da2eaff044cdc7444cb08c73f235849b61d224d825a194ce7c98e",
            38_770_795,
            windows=False,
        ),
    },
    api_url=f"https://api.github.com/repos/denoland/deno/releases/tags/{_DENO_VERSION}",
    pinned_on="2026-10-25",
    homepage="https://github.com/denoland/deno",
    smoke_args=("--version",),
    smoke_expect="deno",
    alternatives=("node",),
    description="JavaScript runtime yt-dlp needs to solve YouTube's challenges",
)

_BEATPORTDL_VERSION = "v1.0.7"
_BEATPORTDL_BASE = f"https://github.com/unspok3n/beatportdl/releases/download/{_BEATPORTDL_VERSION}"


def _beatportdl_asset(name: str, sha256: str, size: int) -> Asset:
    exe = "beatportdl.exe" if name.endswith(".exe") else "beatportdl"
    return Asset(
        url=f"{_BEATPORTDL_BASE}/{name}",
        sha256=sha256,
        archive="raw",
        size=size,
        members={exe: name},
    )


BEATPORTDL = ToolSpec(
    name="beatportdl",
    version=_BEATPORTDL_VERSION,
    executables=("beatportdl",),
    assets={
        WINDOWS_AMD64: _beatportdl_asset(
            "beatportdl-windows-amd64.exe",
            "3c667f8453c73a4f721ea22ed9960683e9cc049b6cdf363f601de4890658700e",
            9_223_168,
        ),
        LINUX_AMD64: _beatportdl_asset(
            "beatportdl-linux-amd64",
            "50b28467c5eeeac40c502038dc0106a8f6358068ad7c6a3e92d04200cf2383e1",
            33_937_064,
        ),
        LINUX_ARM64: _beatportdl_asset(
            "beatportdl-linux-arm64",
            "c7c94bab601e92e6ef81a165af61a0fd48c84b083e4284df8b458cbfd64ac746",
            26_068_368,
        ),
        DARWIN_AMD64: _beatportdl_asset(
            "beatportdl-darwin-amd64",
            "709b5ea0f850c055720937e0cf564182dd5677998274ea2b1b150a88e7583fec",
            19_729_245,
        ),
        DARWIN_ARM64: _beatportdl_asset(
            "beatportdl-darwin-arm64",
            "927fcd00b4ecff3c389aee9932517d00fef02679cc9d294dd117f6a140446c1e",
            9_708_466,
        ),
    },
    api_url=(
        "https://api.github.com/repos/unspok3n/beatportdl/releases/tags/" + _BEATPORTDL_VERSION
    ),
    pinned_on="2026-10-25",
    homepage="https://github.com/unspok3n/beatportdl",
    description="downloads Beatport tracks with the user's streaming plan",
)

# --------------------------------------------------------------------------------------
# cloudflared (checked 2026-12-08)
# --------------------------------------------------------------------------------------

_CLOUDFLARED_VERSION = "2026.12.0"
_CLOUDFLARED_BASE = (
    f"https://github.com/cloudflare/cloudflared/releases/download/{_CLOUDFLARED_VERSION}"
)


def _cloudflared_asset(name: str, sha256: str, size: int) -> Asset:
    url = f"{_CLOUDFLARED_BASE}/{name}"
    if name.endswith(".tgz"):
        # The macOS builds: a gzipped tarball with the executable at its root.
        return Asset(
            url=url,
            sha256=sha256,
            archive="tar.gz",
            size=size,
            members={"cloudflared": "cloudflared"},
        )
    exe = "cloudflared.exe" if name.endswith(".exe") else "cloudflared"
    return Asset(url=url, sha256=sha256, archive="raw", size=size, members={exe: name})


CLOUDFLARED = ToolSpec(
    name="cloudflared",
    version=_CLOUDFLARED_VERSION,
    executables=("cloudflared",),
    assets={
        WINDOWS_AMD64: _cloudflared_asset(
            "cloudflared-windows-amd64.exe",
            "d0e5ea55d46d0d28e5b55029f5a960b08751594634eb75e43652aeeb0082bcba",
            55_584_112,
        ),
        LINUX_AMD64: _cloudflared_asset(
            "cloudflared-linux-amd64",
            "55a73f40dfac9bee4a3bde83d8e8ff9364ba35816c4921adca949dc4fb9ba3ef",
            40_420_102,
        ),
        LINUX_ARM64: _cloudflared_asset(
            "cloudflared-linux-arm64",
            "113022beb797eb4bb1fa4a32f451aac7ea013dbfad1a55ee22b59c424bf2d373",
            37_846_263,
        ),
        DARWIN_AMD64: _cloudflared_asset(
            "cloudflared-darwin-amd64.tgz",
            "09d1bf18ac1659e14d008e4111be2e312b0227173ace39f96219c8e1fa3bf5a7",
            21_901_409,
        ),
        DARWIN_ARM64: _cloudflared_asset(
            "cloudflared-darwin-arm64.tgz",
            "898c3fbb9660b56c1badc03e9cb978e9c503c206dc9ce611126da681de726d60",
            19_979_778,
        ),
    },
    api_url=(
        "https://api.github.com/repos/cloudflare/cloudflared/releases/tags/" + _CLOUDFLARED_VERSION
    ),
    pinned_on="2026-12-08",
    homepage="https://github.com/cloudflare/cloudflared",
    smoke_args=("--version",),
    smoke_expect="cloudflared version",
    description="publishes the party guest page through a Cloudflare tunnel",
)

CATALOG: dict[str, ToolSpec] = {spec.name: spec for spec in (FFMPEG, DENO, BEATPORTDL, CLOUDFLARED)}
TOOL_NAMES: tuple[str, ...] = tuple(CATALOG)


def parse_checksums(text: str, filename: str) -> str | None:
    """The SHA-256 for ``filename`` in a published checksum file, lower case, or None.

    Understands ``sha256sum`` output (``<hash>  <name>`` or ``<hash> *<name>``, as BtbN's
    ``checksums.sha256`` and deno's Linux and macOS ``.sha256sum`` files), and PowerShell's
    ``Get-FileHash`` listing (``Hash : <HASH>`` with ``Path : ...\\<name>``, as deno's
    Windows ``.sha256sum``). A file with a single bare hash counts for any name.
    """
    lines = [line.strip() for line in text.replace("\r", "\n").split("\n") if line.strip()]
    bare: list[str] = []
    ps_hash: str | None = None
    ps_path: str | None = None
    for line in lines:
        key, sep, value = line.partition(":")
        if sep and key.strip().lower() in ("hash", "path", "algorithm"):
            if key.strip().lower() == "hash":
                ps_hash = value.strip().lower()
            elif key.strip().lower() == "path":
                ps_path = value.strip()
            continue
        parts = line.split(None, 1)
        digest = parts[0].lower()
        if not SHA256_RE.fullmatch(digest):
            continue
        if len(parts) == 1:
            bare.append(digest)
            continue
        name = parts[1].strip().lstrip("*").strip()
        if name == filename or name.replace("\\", "/").rsplit("/", 1)[-1] == filename:
            return digest
    if ps_hash and SHA256_RE.fullmatch(ps_hash):
        if ps_path is None or ps_path.replace("\\", "/").rsplit("/", 1)[-1] == filename:
            return ps_hash
    if len(bare) == 1:
        return bare[0]
    return None
