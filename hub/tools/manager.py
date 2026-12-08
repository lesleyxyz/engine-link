"""Finds, downloads, verifies and installs the external tools (see ``catalog.py``).

Lookup order for ``ensure(name)``: the ``[tools.<name>] path`` the user configured, then the
tool on PATH (``prefer_system``), then a managed install under ``<base_dir>/<name>/``, then
a download of the pinned build (``auto_download``). Without an override any managed version
serves (``update`` moves to the catalogue's); with a ``url`` override only that version does.

A download:

1. streams to ``<base_dir>/.tmp/`` with a size cap, a stall timeout and an overall timeout;
2. is checked against its pinned SHA-256 before anything reads it as an archive or runs it
   (a mismatch deletes it);
3. is unpacked into a staging directory next to the target, taking only the executables
   (and a licence file) from a .zip, .tar.xz or .tar.gz: every archive member is checked
   first, and absolute paths, ``..``, drive letters and links pointing out of the archive
   reject the whole archive;
4. gets a ``manifest.json`` (version, SHA-256, source URL, install time, each file's size
   and SHA-256) and, on POSIX, mode 0755;
5. may be smoke-checked (``ffmpeg -version``, ``deno --version``, ``cloudflared
   --version``; never beatportdl, whose first run is an interactive login) from the staging
   directory;
6. is moved to ``<base_dir>/<name>/<version>/`` in one rename. A version directory without a
   valid manifest is ignored, so a crash never leaves a half install in use.

Concurrent ``ensure`` calls for one tool share a lock: one download. A failed download is
not retried by ``ensure`` for ``retry_after_s`` (``install`` always tries). File work runs in
threads; nothing here blocks the event loop except the small, cheap synchronous lookups
(``status``, ``bin_dirs``, ``path_for``), which only stat a few files.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import ipaddress
import json
import logging
import lzma
import os
import secrets as _secrets
import shutil
import stat
import subprocess
import tarfile
import time
import zipfile
import zlib
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from hub.tools.catalog import (
    CATALOG,
    SHA256_RE,
    VERSION_RE,
    ArchiveType,
    HostPlatform,
    ToolError,
    ToolSpec,
    UnsupportedPlatform,
    archive_type_for,
    detect_platform,
    is_newer,
    parse_checksums,
    version_key,
)

MANIFEST_FILE = "manifest.json"
TMP_DIR = ".tmp"
STAGING_PREFIX = ".staging-"
TRASH_PREFIX = ".trash-"
WRITE_CHUNK = 1024 * 1024  # bytes gathered before one threaded write
COPY_CHUNK = 1024 * 1024
MAX_CHECKSUM_FILE_BYTES = 1024 * 1024
MAX_LINK_TARGET_BYTES = 4096
MAX_SMOKE_OUTPUT_CHARS = 2000
USER_AGENT = "engine-link-hub (tool installer)"

Source = Literal["configured", "system", "managed", "missing"]
Runner = Callable[[list[str], float, Path | None], Awaitable[tuple[int, str]]]


# --------------------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------------------


class ToolDisabled(ToolError):
    """``[tools.<name>] enabled = false``."""


class ToolDownloadError(ToolError):
    """The download failed: HTTP error, network error, timeout."""


class ToolTooLarge(ToolDownloadError):
    """The download (or an archive member) is bigger than the configured cap."""


class ToolChecksumError(ToolError):
    """The download's SHA-256 is not the pinned one."""


class UnsafeArchive(ToolError):
    """An archive member would land outside the install directory, or the archive lacks
    what the catalogue says it holds."""


class SmokeCheckFailed(ToolError):
    """The verified tool did not run (wrong architecture, missing system library, ...)."""


# --------------------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------------------


def _is_loopback(host: str | None) -> bool:
    if not host:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class ToolOverride(BaseModel):
    """One ``[tools.<name>]`` table."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    # An executable to use as is (checked before PATH and managed installs). For ffmpeg,
    # ffprobe is expected next to it.
    path: Path | None = None
    # Another build than the catalogue's: ``url`` and ``sha256`` together; ``version`` names
    # its install directory (default "custom-<first 12 hex digits of sha256>").
    url: str | None = None
    sha256: str | None = None
    version: str | None = None

    @field_validator("path", "url", "sha256", "version", mode="before")
    @classmethod
    def _blank_is_none(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value.strip() if isinstance(value, str) else value

    @field_validator("sha256")
    @classmethod
    def _hex_digest(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.lower().removeprefix("sha256:")
        if not SHA256_RE.fullmatch(value):
            raise ValueError("sha256 must be 64 hexadecimal digits")
        return value

    @field_validator("version")
    @classmethod
    def _safe_version(cls, value: str | None) -> str | None:
        if value is not None and not VERSION_RE.fullmatch(value):
            raise ValueError("version may hold letters, digits and . _ + - only")
        return value

    @field_validator("url")
    @classmethod
    def _https_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parts = urlsplit(value)
        if parts.scheme == "https" and parts.hostname:
            return value
        if parts.scheme == "http" and _is_loopback(parts.hostname):
            return value
        raise ValueError("url must be https:// (http:// only for a loopback host)")

    @model_validator(mode="after")
    def _url_and_digest_together(self) -> ToolOverride:
        if (self.url is None) != (self.sha256 is None):
            raise ValueError("url and sha256 go together: a download is always verified")
        if self.version is not None and self.url is None:
            raise ValueError("version needs url and sha256 (the pinned URL is for its version)")
        return self


class ToolsSettings(BaseModel):
    """The ``[tools]`` section."""

    model_config = ConfigDict(extra="forbid")

    auto_download: bool = True  # download a missing tool (in the background at startup)
    prefer_system: bool = True  # a tool already on PATH wins over a managed install
    dir: Path | None = None  # managed installs; None: <data_dir>/tools
    download_timeout_s: float = Field(default=900.0, gt=0)  # one whole download
    stall_timeout_s: float = Field(default=60.0, gt=0)  # connect, or no bytes for this long
    max_download_bytes: int = Field(default=512 * 1024**2, gt=0)
    max_extract_bytes: int = Field(default=1024**3, gt=0)  # all files taken from an archive
    smoke_check: bool = True  # run "<tool> -version" once, after verification
    smoke_timeout_s: float = Field(default=30.0, gt=0)
    retry_after_s: float = Field(default=900.0, ge=0)  # ensure() after a failed download
    ffmpeg: ToolOverride = Field(default_factory=ToolOverride)
    deno: ToolOverride = Field(default_factory=ToolOverride)
    beatportdl: ToolOverride = Field(default_factory=ToolOverride)
    # Only hub run with a party tunnel ([party.tunnel]) uses it.
    cloudflared: ToolOverride = Field(default_factory=ToolOverride)

    def tool(self, name: str) -> ToolOverride:
        value = getattr(self, name, None)
        return value if isinstance(value, ToolOverride) else ToolOverride()


# --------------------------------------------------------------------------------------
# Results
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Plan:
    """What to download for a tool on this host: the catalogue entry with overrides."""

    name: str
    version: str
    url: str
    sha256: str
    archive: ArchiveType
    size: int | None
    members: dict[str, str]  # executable file name -> path in the archive (a hint)
    extras: dict[str, str]
    overridden: bool
    checksum_url: str | None = None


@dataclass(frozen=True)
class InstallResult:
    name: str
    version: str
    path: Path  # the tool's main executable
    changed: bool  # False: it was already installed


@dataclass(frozen=True)
class _Located:
    path: Path
    source: Source
    version: str | None = None
    verified: bool = False
    note: str | None = None


@dataclass(frozen=True)
class _Managed:
    version: str
    directory: Path
    manifest: dict[str, Any]
    installed_at: str = ""


@dataclass
class _Candidate:
    member: str
    path: Path
    size: int
    sha256: str


# --------------------------------------------------------------------------------------
# PATH helpers
# --------------------------------------------------------------------------------------


def _norm(path: str | Path) -> str:
    return os.path.normcase(os.path.abspath(os.fspath(path)))


def _under(path: str | Path, root: str | Path) -> bool:
    p, r = _norm(path), _norm(root)
    return p == r or p.startswith(r.rstrip(os.sep) + os.sep)


def _is_executable_file(path: Path, host: HostPlatform) -> bool:
    try:
        if not path.is_file():
            return False
    except OSError:
        return False
    return host.windows or os.access(path, os.X_OK)


def find_on_path(
    filename: str,
    host: HostPlatform,
    *,
    exclude: Iterable[Path] = (),
    path_env: str | None = None,
) -> Path | None:
    """``filename`` in a PATH directory, skipping directories under ``exclude`` (our own
    install root, which may already be on PATH). Unlike ``shutil.which`` on Windows, the
    current directory is never searched. Blocking (stats files)."""
    path_env = os.environ.get("PATH", "") if path_env is None else path_env
    excluded = [Path(e) for e in exclude]
    for entry in path_env.split(os.pathsep):
        entry = entry.strip().strip('"')
        if not entry or not os.path.isabs(entry):
            continue
        if any(_under(entry, root) for root in excluded):
            continue
        candidate = Path(entry) / filename
        if _is_executable_file(candidate, host):
            return candidate
    return None


def prepend_to_path(dirs: Iterable[Path], env: MutableMapping[str, str] | None = None) -> str:
    """Put ``dirs`` first on ``env["PATH"]`` (default ``os.environ``), once each, keeping
    the order given; returns the new PATH. yt-dlp and the beatportdl resolver look tools up
    on PATH at each run, so this also serves installs that finish after they started."""
    env = os.environ if env is None else env
    front = [os.fspath(d) for d in dirs]
    seen = {_norm(d) for d in front}
    rest = [p for p in env.get("PATH", "").split(os.pathsep) if p and _norm(p) not in seen]
    value = os.pathsep.join([*front, *rest])
    env["PATH"] = value
    return value


# --------------------------------------------------------------------------------------
# Archive safety
# --------------------------------------------------------------------------------------


def member_parts(name: str) -> tuple[str, ...]:
    """An archive member's path as clean parts; ``UnsafeArchive`` for absolute paths, drive
    letters, ``..`` and names Windows would read as a device or alternate data stream."""
    raw = name.replace("\\", "/")
    if "\x00" in raw:
        raise UnsafeArchive(f"archive member with a NUL byte: {name!r}")
    if raw.startswith("/") or (len(raw) >= 2 and raw[1] == ":"):
        raise UnsafeArchive(f"archive member with an absolute path: {name!r}")
    parts = tuple(p for p in raw.split("/") if p not in ("", "."))
    if ".." in parts:
        raise UnsafeArchive(f"archive member escaping the archive: {name!r}")
    if any(":" in p for p in parts):
        raise UnsafeArchive(f"archive member with a ':' in its name: {name!r}")
    return parts


def link_escapes(parts: tuple[str, ...], target: str, *, hard: bool) -> bool:
    """Whether a link at ``parts`` pointing to ``target`` resolves outside the archive. A
    symlink is relative to its own directory, a tar hard link to the archive root."""
    raw = target.replace("\\", "/")
    if not raw or raw.startswith("/") or (len(raw) >= 2 and raw[1] == ":"):
        return True
    base = [] if hard else list(parts[:-1])
    for part in raw.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if not base:
                return True
            base.pop()
        else:
            base.append(part)
    return False


@dataclass
class _Entry:
    name: str
    kind: Literal["file", "dir", "symlink", "hardlink", "other"]
    size: int
    link: str
    open: Callable[[], IO[bytes] | None]


def _zip_entries(zf: zipfile.ZipFile) -> Iterator[_Entry]:
    for info in zf.infolist():
        mode = info.external_attr >> 16
        if info.is_dir():
            kind: Literal["file", "dir", "symlink", "hardlink", "other"] = "dir"
        elif stat.S_ISLNK(mode):
            kind = "symlink"
        elif mode and not stat.S_ISREG(mode) and stat.S_IFMT(mode):
            kind = "other"
        else:
            kind = "file"
        link = ""
        if kind == "symlink":
            if info.file_size > MAX_LINK_TARGET_BYTES:
                raise UnsafeArchive(f"oversized symlink in the archive: {info.filename!r}")
            link = zf.read(info).decode("utf-8", "replace")

        def opener(info: zipfile.ZipInfo = info) -> IO[bytes]:
            return zf.open(info)

        yield _Entry(info.filename, kind, info.file_size, link, opener)


def _tar_entries(tf: tarfile.TarFile) -> Iterator[_Entry]:
    for member in tf:
        if member.isdir():
            kind: Literal["file", "dir", "symlink", "hardlink", "other"] = "dir"
        elif member.issym():
            kind = "symlink"
        elif member.islnk():
            kind = "hardlink"
        elif member.isfile():
            kind = "file"
        else:
            kind = "other"

        def opener(member: tarfile.TarInfo = member) -> IO[bytes] | None:
            return tf.extractfile(member)

        yield _Entry(member.name, kind, member.size, member.linkname, opener)


def _copy_hashed(src: IO[bytes], dest: Path, limit: int) -> tuple[int, str]:
    hasher = hashlib.sha256()
    size = 0
    with dest.open("xb") as out:
        while chunk := src.read(COPY_CHUNK):
            size += len(chunk)
            if size > limit:
                raise ToolTooLarge(f"an archive member is larger than {limit} bytes")
            hasher.update(chunk)
            out.write(chunk)
    return size, hasher.hexdigest()


def _hash_file(path: Path) -> tuple[int, str]:
    hasher = hashlib.sha256()
    size = 0
    with path.open("rb") as fh:
        while chunk := fh.read(COPY_CHUNK):
            size += len(chunk)
            hasher.update(chunk)
    return size, hasher.hexdigest()


def extract_members(
    archive: Path,
    kind: ArchiveType,
    wanted: Mapping[str, str],
    staging: Path,
    *,
    max_bytes: int,
    optional: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Copy the members named in ``wanted`` (file name -> path hint) from a zip, tar.xz or
    tar.gz into ``staging`` as flat files; returns each file's size and SHA-256.

    Every member is checked, wanted or not: one unsafe path or link rejects the archive. A
    wanted file is the member at its hinted path, else the only regular file with that
    base name. ``optional`` files (a licence) are taken when present. Blocking.
    """
    optional = dict(optional or {})
    targets = {**optional, **wanted}
    by_name: dict[str, list[_Candidate]] = {name: [] for name in targets}
    total = 0
    counter = 0
    with contextlib.ExitStack() as stack:
        if kind == "zip":
            zf = stack.enter_context(zipfile.ZipFile(archive))
            entries: Iterator[_Entry] = _zip_entries(zf)
        elif kind in ("tar.xz", "tar.gz"):
            mode: Literal["r:xz", "r:gz"] = "r:xz" if kind == "tar.xz" else "r:gz"
            tf = stack.enter_context(tarfile.open(archive, mode=mode))
            entries = _tar_entries(tf)
        else:
            raise ToolError(f"not an archive type: {kind}")
        for entry in entries:
            parts = member_parts(entry.name)
            if entry.kind in ("symlink", "hardlink"):
                if link_escapes(parts, entry.link, hard=entry.kind == "hardlink"):
                    raise UnsafeArchive(
                        f"archive link escaping the archive: {entry.name!r} -> {entry.link!r}"
                    )
                continue
            if entry.kind == "other":
                raise UnsafeArchive(f"archive member is not a file or directory: {entry.name!r}")
            if entry.kind != "file" or not parts:
                continue
            joined = "/".join(parts)
            base = parts[-1]
            for name, hint in targets.items():
                exact = joined == "/".join(member_parts(hint))
                if not exact and base != name:
                    continue
                if entry.size > max_bytes - total:
                    raise ToolTooLarge(f"{entry.name!r} would exceed {max_bytes} bytes unpacked")
                src = entry.open()
                if src is None:
                    raise UnsafeArchive(f"cannot read archive member {entry.name!r}")
                counter += 1
                dest = staging / f".member-{counter}"
                with src:
                    size, digest = _copy_hashed(src, dest, max_bytes - total)
                total += size
                by_name[name].append(_Candidate(joined, dest, size, digest))
                break
    files: dict[str, dict[str, Any]] = {}
    for name, candidates in by_name.items():
        hint = "/".join(member_parts(targets[name]))
        chosen = [c for c in candidates if c.member == hint] or candidates
        if not chosen:
            if name in wanted:
                raise UnsafeArchive(f"the archive has no {name} (expected at {hint})")
            continue
        if len(chosen) > 1:
            if name not in wanted:
                continue  # an optional file (a licence) is not worth guessing
            raise UnsafeArchive(
                f"the archive has several {name}: " + ", ".join(c.member for c in chosen)
            )
        (pick,) = chosen
        os.replace(pick.path, staging / name)
        files[name] = {"size": pick.size, "sha256": pick.sha256}
    for leftover in staging.glob(".member-*"):
        with contextlib.suppress(OSError):
            leftover.unlink()
    return files


def _make_executable(path: Path) -> None:
    os.chmod(path, 0o755)


# --------------------------------------------------------------------------------------
# Smoke check
# --------------------------------------------------------------------------------------


async def run_program(argv: list[str], timeout: float, cwd: Path | None) -> tuple[int, str]:
    """Run ``argv`` with no input; its exit status and (bounded) output. Kills it after
    ``timeout`` seconds and raises ``TimeoutError``."""
    kwargs: dict[str, Any] = {}
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        cwd=os.fspath(cwd) if cwd else None,
        **kwargs,
    )
    try:
        async with asyncio.timeout(timeout):
            out, _ = await proc.communicate()
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(proc.wait(), 5.0)
        raise
    return proc.returncode or 0, out.decode("utf-8", "replace")[:MAX_SMOKE_OUTPUT_CHARS]


# --------------------------------------------------------------------------------------
# The manager
# --------------------------------------------------------------------------------------


class ToolManager:
    """Keeps the catalogue's tools available (see the module docstring)."""

    def __init__(
        self,
        base_dir: Path,
        *,
        settings: ToolsSettings,
        http: httpx.AsyncClient | None = None,
        log: logging.Logger | None = None,
        platform: HostPlatform | None = None,
        catalog: Mapping[str, ToolSpec] | None = None,
        runner: Runner | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.base_dir = Path(os.path.abspath(base_dir))
        self.settings = settings
        self.host = platform or detect_platform()
        self._catalog = dict(CATALOG if catalog is None else catalog)
        self._http = http
        self._own_http: httpx.AsyncClient | None = None
        self._log = log or logging.getLogger("hub.tools")
        self._runner = runner or run_program
        self._clock = clock
        self._locks: dict[str, asyncio.Lock] = {}
        self._failed_at: dict[str, float] = {}
        self._client_lock = asyncio.Lock()

    # -- catalogue ----------------------------------------------------------------------

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(self._catalog)

    def spec(self, name: str) -> ToolSpec:
        try:
            return self._catalog[name]
        except KeyError:
            known = ", ".join(self.names)
            raise ToolError(f"unknown tool {name!r} (known: {known})") from None

    def plan(self, name: str) -> Plan:
        """What ``install(name)`` downloads on this host. ``UnsupportedPlatform`` when the
        catalogue has no build for it and no ``url`` override is set."""
        spec = self.spec(name)
        override = self.settings.tool(name)
        executables = [self.host.exe(e) for e in spec.executables]
        if override.url is not None and override.sha256 is not None:
            try:
                pinned = spec.asset_for(self.host)
                hints, extras = dict(pinned.members), dict(pinned.extras)
            except UnsupportedPlatform:
                hints, extras = {}, {}
            archive = archive_type_for(override.url)
            if archive == "raw" and len(executables) > 1:
                raise ToolError(
                    f"{name}: a single-file download cannot hold {', '.join(executables)};"
                    " point url at a .zip, .tar.xz or .tar.gz"
                )
            return Plan(
                name=name,
                version=override.version or f"custom-{override.sha256[:12]}",
                url=override.url,
                sha256=override.sha256,
                archive=archive,
                size=None,
                members={exe: hints.get(exe, exe) for exe in executables},
                extras=extras if archive != "raw" else {},
                overridden=True,
            )
        asset = spec.asset_for(self.host)
        return Plan(
            name=name,
            version=spec.version,
            url=asset.url,
            sha256=asset.sha256,
            archive=asset.archive,
            size=asset.size,
            members={exe: asset.members.get(exe, exe) for exe in executables},
            extras=dict(asset.extras),
            overridden=False,
            checksum_url=asset.checksum_url,
        )

    # -- lookups (synchronous, cheap) ----------------------------------------------------

    def _primary(self, spec: ToolSpec) -> str:
        return self.host.exe(spec.executables[0])

    def _configured(self, spec: ToolSpec) -> _Located | None:
        path = self.settings.tool(spec.name).path
        if path is None:
            return None
        path = path.expanduser()
        if path.is_dir():
            path = path / self._primary(spec)
        if _is_executable_file(path, self.host):
            return _Located(path, "configured")
        self._log.warning("[tools.%s] path %s is not an executable file; ignored", spec.name, path)
        return None

    def _system(self, spec: ToolSpec) -> _Located | None:
        names = [self._primary(spec)]
        with contextlib.suppress(UnsupportedPlatform):
            asset = spec.asset_for(self.host)
            if asset.archive == "raw":  # a release asset name on PATH (beatportdl-linux-arm64)
                asset_name = asset.url.rsplit("/", 1)[-1]
                if asset_name not in names:
                    names.append(asset_name)
        for name in names:
            found = find_on_path(name, self.host, exclude=[self.base_dir])
            if found is None:
                continue
            others = [self.host.exe(e) for e in spec.executables[1:]]
            if all(find_on_path(o, self.host, exclude=[self.base_dir]) for o in others):
                return _Located(found, "system")
        return None

    def _alternative(self, spec: ToolSpec) -> Path | None:
        for alt in spec.alternatives:
            found = find_on_path(self.host.exe(alt), self.host, exclude=[self.base_dir])
            if found is not None:
                return found
        return None

    def _read_manifest(self, name: str, directory: Path) -> _Managed | None:
        try:
            data = json.loads((directory / MANIFEST_FILE).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(data, dict) or data.get("tool") != name:
            return None
        if data.get("version") != directory.name or data.get("platform") != self.host.key:
            return None
        files = data.get("files")
        executables = data.get("executables")
        if not isinstance(files, dict) or not isinstance(executables, list) or not executables:
            return None
        for filename, info in files.items():
            if not isinstance(info, dict) or os.path.basename(filename) != filename:
                return None
            try:
                if (directory / filename).stat().st_size != info.get("size"):
                    return None
            except OSError:
                return None
        if any(exe not in files for exe in executables):
            return None
        return _Managed(directory.name, directory, data, str(data.get("installed_at", "")))

    def managed_installs(self, name: str) -> list[_Managed]:
        """Valid managed installs of ``name``, newest version first. Blocking (cheap)."""
        root = self.base_dir / name
        try:
            dirs = [d for d in root.iterdir() if d.is_dir() and not d.name.startswith(".")]
        except OSError:
            return []
        found = [m for d in dirs if (m := self._read_manifest(name, d)) is not None]

        def key(m: _Managed) -> tuple[int, tuple[int, ...], str]:
            vk = version_key(m.version)
            return (1 if vk is not None else 0, vk or (), m.installed_at)

        return sorted(found, key=key, reverse=True)

    def _managed(self, spec: ToolSpec) -> _Located | None:
        installs = self.managed_installs(spec.name)
        if self.settings.tool(spec.name).url is not None:
            # An explicit build: only that one serves.
            try:
                version = self.plan(spec.name).version
            except ToolError:
                return None
            installs = [m for m in installs if m.version == version]
        if not installs:
            return None
        best = installs[0]
        exe = best.manifest["executables"][0]
        return _Located(best.directory / exe, "managed", best.version, verified=True)

    def _locate(self, name: str) -> _Located | None:
        spec = self.spec(name)
        found = self._configured(spec)
        if found is None and self.settings.prefer_system:
            found = self._system(spec)
        if found is None:
            found = self._managed(spec)
        return found

    def path_for(self, name: str) -> Path | None:
        """The executable ``ensure`` would return right now, without downloading."""
        if not self.settings.tool(name).enabled:
            return None
        found = self._locate(name)
        return found.path if found else None

    def bin_dirs(self) -> list[Path]:
        """Directories to put first on PATH so yt-dlp and beatportdl find the tools in use:
        managed installs, and configured executables that carry the tool's usual name."""
        dirs: list[Path] = []
        for name in self.names:
            if not self.settings.tool(name).enabled:
                continue
            found = self._locate(name)
            if found is None or found.source == "system":
                continue
            if found.source == "configured" and found.path.name != self._primary(self.spec(name)):
                continue
            if found.path.parent not in dirs:
                dirs.append(found.path.parent)
        return dirs

    def status(self) -> list[dict[str, Any]]:
        """One row per tool: name, version, path, source (configured, system, managed,
        missing), verified (a managed install whose files match its manifest by name and
        size; a full SHA-256 re-hash is ``verify()``, which is too slow for this), plus
        enabled, pinned_version, update_available and note."""
        rows: list[dict[str, Any]] = []
        for name in self.names:
            spec = self.spec(name)
            enabled = self.settings.tool(name).enabled
            note: str | None = None
            try:
                pinned: str | None = self.plan(name).version
            except ToolError as exc:
                pinned, note = None, str(exc)
            found = self._locate(name) if enabled else None
            if not enabled:
                note = "disabled in [tools]"
            elif found is None:
                alt = self._alternative(spec)
                if alt is not None:
                    note = f"{alt.name} on PATH does the job"
                elif note is None:
                    note = "downloaded on demand" if self.settings.auto_download else None
            update = bool(
                found is not None
                and found.source == "managed"
                and found.version
                and pinned
                and is_newer(pinned, found.version)
            )
            rows.append(
                {
                    "name": name,
                    "version": found.version if found else None,
                    "path": str(found.path) if found else None,
                    "source": found.source if found else "missing",
                    "verified": bool(found and found.verified),
                    "enabled": enabled,
                    "pinned_version": pinned,
                    "update_available": update,
                    "note": note,
                }
            )
        return rows

    # -- async API -----------------------------------------------------------------------

    def _lock(self, name: str) -> asyncio.Lock:
        lock = self._locks.get(name)
        if lock is None:
            lock = self._locks[name] = asyncio.Lock()
        return lock

    async def ensure(self, name: str) -> Path | None:
        """The tool's executable: configured, on PATH, managed, or downloaded now (when
        ``auto_download``). None when disabled, missing or the download failed (logged)."""
        spec = self.spec(name)
        if not self.settings.tool(name).enabled:
            return None
        found = await asyncio.to_thread(self._locate, name)
        if found is not None:
            return found.path
        if not self.settings.auto_download:
            return None
        async with self._lock(name):
            found = await asyncio.to_thread(self._locate, name)
            if found is not None:
                return found.path
            failed = self._failed_at.get(name)
            if failed is not None and self._clock() - failed < self.settings.retry_after_s:
                return None
            try:
                result = await self._install_locked(spec, force=False)
            except Exception as exc:  # never raise from ensure: startup relies on it
                self._failed_at[name] = self._clock()
                self._log.warning("%s is unavailable: %s", name, exc)
                return None
            self._failed_at.pop(name, None)
            return result.path

    async def ensure_all(self, names: Iterable[str] | None = None) -> dict[str, Path | None]:
        """``ensure`` for several tools at once (default: all enabled). A tool whose
        alternative is on PATH (node for deno) is not downloaded when ``prefer_system``."""
        candidates = self.names if names is None else tuple(names)
        wanted = [n for n in candidates if self.settings.tool(n).enabled]

        async def one(name: str) -> Path | None:
            spec = self.spec(name)
            found = await asyncio.to_thread(self._locate, name)
            if found is not None:
                return found.path
            if self.settings.prefer_system:
                alt = await asyncio.to_thread(self._alternative, spec)
                if alt is not None:
                    self._log.info("%s not downloaded: %s is on PATH", name, alt)
                    return None
            try:
                return await self.ensure(name)
            except Exception as exc:  # one tool never sinks the others
                self._log.warning("%s is unavailable: %s", name, exc)
                return None

        results = await asyncio.gather(*(one(n) for n in wanted))
        return dict(zip(wanted, results, strict=True))

    async def install(self, name: str, *, force: bool = False) -> InstallResult:
        """Download and install the catalogue (or override) version as a managed install;
        a no-op when it is installed already, unless ``force``. Raises ``ToolError``."""
        spec = self.spec(name)
        if not self.settings.tool(name).enabled:
            raise ToolDisabled(f"{name} is disabled in [tools.{name}]")
        async with self._lock(name):
            result = await self._install_locked(spec, force=force)
        self._failed_at.pop(name, None)
        return result

    async def update(self, name: str) -> InstallResult:
        """Install the catalogue version when it is newer than the newest managed one (or
        nothing is managed yet), then remove the older managed versions."""
        spec = self.spec(name)
        if not self.settings.tool(name).enabled:
            raise ToolDisabled(f"{name} is disabled in [tools.{name}]")
        async with self._lock(name):
            plan = self.plan(name)
            installs = await asyncio.to_thread(self.managed_installs, name)
            current = installs[0] if installs else None
            if current is not None and not is_newer(plan.version, current.version):
                exe = current.manifest["executables"][0]
                return InstallResult(name, current.version, current.directory / exe, False)
            result = await self._install_locked(spec, force=False)
            await asyncio.to_thread(self._prune, name, result.version)
        self._failed_at.pop(name, None)
        return result

    async def verify(self, name: str) -> bool:
        """Re-hash the newest managed install's files against its manifest."""
        installs = await asyncio.to_thread(self.managed_installs, name)
        if not installs:
            return False
        best = installs[0]

        def check() -> bool:
            for filename, info in best.manifest["files"].items():
                try:
                    _, digest = _hash_file(best.directory / filename)
                except OSError:
                    return False
                if not hmac.compare_digest(digest, str(info.get("sha256", ""))):
                    return False
            return True

        return await asyncio.to_thread(check)

    async def published_sha256(self, name: str) -> str | None:
        """The SHA-256 the project publishes for the pinned asset (its checksum file), to
        cross-check the catalogue; None when it publishes none."""
        plan = self.plan(name)
        if plan.checksum_url is None:
            return None
        client = await self._client()
        async with asyncio.timeout(self.settings.stall_timeout_s):
            async with client.stream(
                "GET", plan.checksum_url, follow_redirects=True, timeout=self._timeout()
            ) as resp:
                if resp.status_code != 200:
                    raise ToolDownloadError(f"{plan.checksum_url}: HTTP {resp.status_code}")
                body = bytearray()
                async for chunk in resp.aiter_bytes():
                    body += chunk
                    if len(body) > MAX_CHECKSUM_FILE_BYTES:
                        raise ToolTooLarge(f"{plan.checksum_url} is too large for a checksum file")
        filename = plan.url.rsplit("/", 1)[-1]
        return parse_checksums(body.decode("utf-8", "replace"), filename)

    async def aclose(self) -> None:
        """Close the HTTP client this manager created (never the one passed in)."""
        client, self._own_http = self._own_http, None
        if client is not None:
            await client.aclose()

    # -- internals -----------------------------------------------------------------------

    def _timeout(self) -> httpx.Timeout:
        return httpx.Timeout(self.settings.stall_timeout_s)

    async def _client(self) -> httpx.AsyncClient:
        if self._http is not None:
            return self._http
        async with self._client_lock:
            if self._own_http is None:
                # Building a client loads CA certificates from disk: off the event loop.
                self._own_http = await asyncio.to_thread(
                    httpx.AsyncClient,
                    timeout=self._timeout(),
                    follow_redirects=True,
                    headers={"User-Agent": USER_AGENT},
                )
            return self._own_http

    async def _install_locked(self, spec: ToolSpec, *, force: bool) -> InstallResult:
        plan = self.plan(spec.name)
        target = self.base_dir / spec.name / plan.version
        if not force:
            existing = await asyncio.to_thread(self._read_manifest, spec.name, target)
            if existing is not None:
                exe = existing.manifest["executables"][0]
                return InstallResult(spec.name, plan.version, target / exe, False)
        await asyncio.to_thread(self._clean_stale, spec.name)
        token = _secrets.token_hex(6)
        tmp = self.base_dir / TMP_DIR / f"{spec.name}-{token}.download"
        staging = self.base_dir / spec.name / f"{STAGING_PREFIX}{plan.version}-{token}"
        try:
            await asyncio.to_thread(tmp.parent.mkdir, parents=True, exist_ok=True)
            self._log.info("downloading %s %s from %s", spec.name, plan.version, plan.url)
            await self._download(plan, tmp)
            # Verified: only now is the file read as an archive.
            await asyncio.to_thread(self._unpack, plan, tmp, staging)
            if self.settings.smoke_check and spec.smoke_args is not None:
                await self._smoke(spec, staging / self._primary(spec))
            await asyncio.to_thread(self._commit, staging, target, spec.name, plan.sha256, force)
        except (
            OSError,
            zipfile.BadZipFile,
            tarfile.TarError,
            lzma.LZMAError,
            zlib.error,
            EOFError,
        ) as exc:
            # Disk full, permissions, a corrupt (yet hash-matching override) archive:
            # callers only ever see ToolError, so ensure() backs off and never raises.
            raise ToolError(f"{spec.name} {plan.version}: install failed: {exc}") from exc
        finally:
            await asyncio.to_thread(self._discard, tmp, staging)
        self._log.info("installed %s %s in %s", spec.name, plan.version, target)
        return InstallResult(spec.name, plan.version, target / self._primary(spec), True)

    async def _download(self, plan: Plan, dest: Path) -> None:
        limit = self.settings.max_download_bytes
        if plan.size is not None and plan.size > limit:
            raise ToolTooLarge(
                f"{plan.name} {plan.version} is {plan.size} bytes; max_download_bytes is {limit}"
            )
        client = await self._client()
        hasher = hashlib.sha256()
        received = 0
        host = urlsplit(plan.url).hostname or plan.url
        try:
            async with asyncio.timeout(self.settings.download_timeout_s):
                async with client.stream(
                    "GET", plan.url, follow_redirects=True, timeout=self._timeout()
                ) as resp:
                    if resp.status_code != 200:
                        raise ToolDownloadError(f"{plan.name}: HTTP {resp.status_code} from {host}")
                    declared = resp.headers.get("content-length", "")
                    if declared.isdigit() and int(declared) > limit:
                        raise ToolTooLarge(
                            f"{plan.name}: {declared} bytes; max_download_bytes is {limit}"
                        )
                    fh = await asyncio.to_thread(dest.open, "xb")
                    try:
                        pending = bytearray()
                        async for chunk in resp.aiter_bytes():
                            received += len(chunk)
                            if received > limit:
                                raise ToolTooLarge(
                                    f"{plan.name}: more than max_download_bytes ({limit})"
                                )
                            pending += chunk
                            if len(pending) >= WRITE_CHUNK:
                                data = bytes(pending)
                                pending.clear()
                                await asyncio.to_thread(_write_hashed, fh, hasher, data)
                        if pending:
                            await asyncio.to_thread(_write_hashed, fh, hasher, bytes(pending))
                    finally:
                        await asyncio.to_thread(fh.close)
        except TimeoutError as exc:
            raise ToolDownloadError(
                f"{plan.name}: download timed out after {self.settings.download_timeout_s:g} s"
            ) from exc
        except httpx.HTTPError as exc:
            raise ToolDownloadError(f"{plan.name}: {type(exc).__name__} from {host}") from exc
        digest = hasher.hexdigest()
        if not hmac.compare_digest(digest, plan.sha256):
            raise ToolChecksumError(
                f"{plan.name} {plan.version}: SHA-256 mismatch (expected {plan.sha256},"
                f" got {digest}); the download was discarded"
            )

    def _unpack(self, plan: Plan, download: Path, staging: Path) -> None:
        staging.mkdir(parents=True)
        if plan.archive == "raw":
            (exe,) = plan.members
            size, digest = download.stat().st_size, plan.sha256
            os.replace(download, staging / exe)
            files = {exe: {"size": size, "sha256": digest}}
        else:
            files = extract_members(
                download,
                plan.archive,
                plan.members,
                staging,
                max_bytes=self.settings.max_extract_bytes,
                optional=plan.extras,
            )
        if not self.host.windows:
            for exe in plan.members:
                _make_executable(staging / exe)
        manifest = {
            "tool": plan.name,
            "version": plan.version,
            "platform": self.host.key,
            "url": plan.url,
            "sha256": plan.sha256,
            "archive": plan.archive,
            "installed_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "executables": list(plan.members),
            "files": files,
        }
        path = staging / MANIFEST_FILE
        with path.open("x", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2)
            fh.flush()
            os.fsync(fh.fileno())

    async def _smoke(self, spec: ToolSpec, exe: Path) -> None:
        argv = [os.fspath(exe), *(spec.smoke_args or ())]
        try:
            code, output = await self._runner(argv, self.settings.smoke_timeout_s, exe.parent)
        except TimeoutError as exc:
            raise SmokeCheckFailed(
                f"{spec.name} did not answer {' '.join(spec.smoke_args or ())}"
                f" within {self.settings.smoke_timeout_s:g} s"
            ) from exc
        except OSError as exc:
            raise SmokeCheckFailed(f"{spec.name} does not run here: {exc}") from exc
        expect = (spec.smoke_expect or "").lower()
        if code != 0 or expect not in output.lower():
            first = output.strip().splitlines()[0][:200] if output.strip() else "no output"
            raise SmokeCheckFailed(f"{spec.name} smoke check failed (exit {code}): {first}")

    def _commit(self, staging: Path, target: Path, name: str, sha256: str, force: bool) -> None:
        if not force:
            # Another hub process sharing tools.dir may have finished the same build
            # meanwhile and be running it: keep that one instead of swapping it out.
            existing = self._read_manifest(name, target)
            if existing is not None and existing.manifest.get("sha256") == sha256:
                return
        trash: Path | None = None
        if target.exists():
            trash = target.with_name(f"{TRASH_PREFIX}{target.name}-{_secrets.token_hex(4)}")
            try:
                os.replace(target, trash)
            except OSError as exc:
                raise ToolError(
                    f"cannot replace {target} ({exc.strerror or exc}); is the tool running?"
                ) from exc
        try:
            _replace_with_retry(staging, target)
        except OSError:
            if trash is not None:
                with contextlib.suppress(OSError):
                    os.replace(trash, target)
            raise
        if trash is not None:
            shutil.rmtree(trash, ignore_errors=True)

    def _discard(self, *paths: Path) -> None:
        for path in paths:
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            else:
                with contextlib.suppress(FileNotFoundError, OSError):
                    path.unlink()

    def _clean_stale(self, name: str) -> None:
        """Leftovers of a crashed install: temp downloads, staging and trash directories.
        Only old ones, in case another hub process shares the directory."""
        horizon = time.time() - (self.settings.download_timeout_s + 3600)
        candidates = [
            *(self.base_dir / TMP_DIR).glob(f"{name}-*"),
            *(self.base_dir / name).glob(f"{STAGING_PREFIX}*"),
            *(self.base_dir / name).glob(f"{TRASH_PREFIX}*"),
        ]
        for path in candidates:
            with contextlib.suppress(OSError):
                if path.stat().st_mtime < horizon:
                    self._discard(path)

    def _prune(self, name: str, keep: str) -> None:
        root = self.base_dir / name
        with contextlib.suppress(OSError):
            for directory in root.iterdir():
                skip = directory.name == keep or directory.name.startswith(".")
                if directory.is_dir() and not skip:
                    # A running copy (Windows) cannot be removed; the next update retries.
                    shutil.rmtree(directory, ignore_errors=True)


def _replace_with_retry(src: Path, dest: Path, attempts: int = 20, delay_s: float = 0.25) -> None:
    """``os.replace``, retried on Windows: a virus scanner may still hold an executable the
    smoke check just ran, and the rename fails with "access denied" until it lets go."""
    for attempt in range(attempts):
        try:
            os.replace(src, dest)
            return
        except PermissionError:
            if os.name != "nt" or attempt == attempts - 1:
                raise
            time.sleep(delay_s)


def _write_hashed(fh: IO[bytes], hasher: Any, data: bytes) -> None:
    hasher.update(data)
    fh.write(data)
