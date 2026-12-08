"""hub/tools/manager.py: ToolManager lookups, downloads, verification and installs.

Downloads are served by respx from fake assets built here (a raw binary, a .zip, a .tar.xz
with the catalogue's inner layout), never from the internet, and nothing downloaded is run
except through a fake runner; one POSIX test runs a shell script it wrote itself. The live
test downloads the real pinned deno for this machine (``--live``).
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import io
import json
import logging
import os
import stat
import sys
import tarfile
import time
import zipfile
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from hub.tools import manager as mgr
from hub.tools.catalog import CATALOG, Asset, HostPlatform, ToolSpec, UnsupportedPlatform
from hub.tools.cli import format_status, tools_command
from hub.tools.manager import (
    MANIFEST_FILE,
    SmokeCheckFailed,
    ToolChecksumError,
    ToolDisabled,
    ToolDownloadError,
    ToolError,
    ToolManager,
    ToolsSettings,
    ToolTooLarge,
    UnsafeArchive,
    run_program,
)

WINDOWS = HostPlatform("windows", "amd64")
LINUX = HostPlatform("linux", "amd64")
ARM = HostPlatform("linux", "arm64")
BASE_URL = "https://tools.test/releases"
LOG = logging.getLogger("test.tools")


# --------------------------------------------------------------------------------------
# Fake releases
# --------------------------------------------------------------------------------------


def zip_bytes(files: dict[str, bytes], *, symlinks: dict[str, str] | None = None) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in files.items():
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | 0o755) << 16
            zf.writestr(info, data)
        for name, target in (symlinks or {}).items():
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = (stat.S_IFLNK | 0o777) << 16
            zf.writestr(info, target)
    return buf.getvalue()


def tar_xz_bytes(files: dict[str, bytes], *, symlinks: dict[str, str] | None = None) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:xz") as tf:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755
            tf.addfile(info, io.BytesIO(data))
        for name, target in (symlinks or {}).items():
            info = tarfile.TarInfo(name)
            info.type, info.linkname = tarfile.SYMTYPE, target
            tf.addfile(info)
    return buf.getvalue()


def tar_gz_bytes(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclasses.dataclass
class Release:
    """A fake catalogue for one host and version, and the bodies its URLs serve."""

    host: HostPlatform
    version: str
    catalog: dict[str, ToolSpec]
    bodies: dict[str, bytes]

    def url(self, name: str) -> str:
        return self.catalog[name].assets[self.host.key].url

    def with_body(self, name: str, body: bytes, *, fix_sha: bool = True) -> Release:
        """The same release with ``name``'s asset replaced (by default re-pinned)."""
        spec = self.catalog[name]
        asset = spec.assets[self.host.key]
        new_asset = dataclasses.replace(
            asset, sha256=sha(body) if fix_sha else asset.sha256, size=len(body)
        )
        catalog = dict(self.catalog)
        catalog[name] = dataclasses.replace(spec, assets={self.host.key: new_asset})
        return Release(self.host, self.version, catalog, {**self.bodies, asset.url: body})


def make_release(host: HostPlatform, version: str = "v1.0.0") -> Release:
    exe = host.exe
    tag = f"{BASE_URL}/{version}"
    bodies: dict[str, bytes] = {}
    catalog: dict[str, ToolSpec] = {}

    # ffmpeg: zip on Windows, tar.xz on Linux, with BtbN's layout.
    top = f"ffmpeg-{version}-{host.key}"
    files = {
        f"{top}/bin/{exe('ffmpeg')}": b"fake ffmpeg " + version.encode(),
        f"{top}/bin/{exe('ffprobe')}": b"fake ffprobe " + version.encode(),
        f"{top}/bin/{exe('ffplay')}": b"fake ffplay",
        f"{top}/LICENSE.txt": b"GPL",
        f"{top}/doc/ffmpeg.html": b"<html></html>",
    }
    ext = "zip" if host.windows else "tar.xz"
    body = zip_bytes(files) if host.windows else tar_xz_bytes(files)
    url = f"{tag}/{top}.{ext}"
    bodies[url] = body
    catalog["ffmpeg"] = dataclasses.replace(
        CATALOG["ffmpeg"],
        version=version,
        assets={
            host.key: Asset(
                url=url,
                sha256=sha(body),
                archive="zip" if host.windows else "tar.xz",
                size=len(body),
                members={
                    exe("ffmpeg"): f"{top}/bin/{exe('ffmpeg')}",
                    exe("ffprobe"): f"{top}/bin/{exe('ffprobe')}",
                },
                extras={"LICENSE.txt": f"{top}/LICENSE.txt"},
            )
        },
    )

    # deno: a zip holding the executable at its root.
    body = zip_bytes({exe("deno"): b"fake deno " + version.encode()})
    url = f"{tag}/deno-{host.key}.zip"
    bodies[url] = body
    catalog["deno"] = dataclasses.replace(
        CATALOG["deno"],
        version=version,
        assets={
            host.key: Asset(
                url=url,
                sha256=sha(body),
                archive="zip",
                size=len(body),
                members={exe("deno"): exe("deno")},
            )
        },
    )

    # beatportdl: the raw executable.
    asset_name = f"beatportdl-{host.key}" + (".exe" if host.windows else "")
    body = b"fake beatportdl " + version.encode()
    url = f"{tag}/{asset_name}"
    bodies[url] = body
    catalog["beatportdl"] = dataclasses.replace(
        CATALOG["beatportdl"],
        version=version,
        assets={
            host.key: Asset(
                url=url,
                sha256=sha(body),
                archive="raw",
                size=len(body),
                members={exe("beatportdl"): asset_name},
            )
        },
    )
    return Release(host, version, catalog, bodies)


def serve(router: respx.MockRouter, release: Release) -> dict[str, respx.Route]:
    return {
        url: router.get(url).mock(return_value=httpx.Response(200, content=body))
        for url, body in release.bodies.items()
    }


async def chunked(data: bytes, delay: float, size: int = 64) -> AsyncIterator[bytes]:
    for i in range(0, len(data), size):
        await asyncio.sleep(delay)
        yield data[i : i + size]


class FakeRunner:
    """Stands in for running the tool: records the call and answers like the tool would."""

    def __init__(self, code: int = 0, output: str | None = None, exc: Exception | None = None):
        self.code, self.output, self.exc = code, output, exc
        self.calls: list[tuple[list[str], float, Path | None]] = []

    async def __call__(self, argv: list[str], timeout: float, cwd: Path | None) -> tuple[int, str]:
        self.calls.append((argv, timeout, cwd))
        exists = await asyncio.to_thread(os.path.isfile, argv[0])
        assert exists, "the smoke check runs the extracted, verified file"
        if self.exc is not None:
            raise self.exc
        output = self.output
        if output is None:
            output = f"{Path(argv[0]).stem} version 1.0 (fake)"
        return self.code, output


# --------------------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------------------


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False, assert_all_mocked=True) as r:
        yield r


@pytest.fixture
async def http(router: respx.MockRouter) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient() as client:
        yield client


@pytest.fixture
def empty_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """PATH holds one empty directory, so no real ffmpeg/deno/node is found."""
    path = tmp_path / "path-bin"
    path.mkdir()
    monkeypatch.setenv("PATH", str(path))
    return path


def settings(**kwargs: Any) -> ToolsSettings:
    kwargs.setdefault("smoke_check", False)
    return ToolsSettings.model_validate(kwargs)


def manager(
    tmp_path: Path,
    release: Release,
    http: httpx.AsyncClient | None,
    *,
    runner: FakeRunner | None = None,
    clock: Any = time.monotonic,
    **kwargs: Any,
) -> ToolManager:
    return ToolManager(
        tmp_path / "tools",
        settings=settings(**kwargs),
        http=http,
        log=LOG,
        platform=release.host,
        catalog=release.catalog,
        runner=runner or FakeRunner(),
        clock=clock,
    )


def put_exe(directory: Path, name: str, body: bytes = b"#!/bin/sh\necho system\n") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_bytes(body)
    path.chmod(0o755)
    return path


def leftovers(base: Path) -> list[str]:
    """Temporary downloads, staging and trash directories left under ``base``."""
    found = []
    for path in base.rglob("*"):
        rel = path.relative_to(base).as_posix()
        if rel.startswith(".tmp/") or "/.staging-" in f"/{rel}" or "/.trash-" in f"/{rel}":
            found.append(rel)
    return found


# --------------------------------------------------------------------------------------
# Lookup order
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize("host", [WINDOWS, LINUX], ids=["windows", "linux"])
async def test_downloads_installs_and_writes_a_manifest(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    host: HostPlatform,
) -> None:
    release = make_release(host)
    routes = serve(router, release)
    tools = manager(tmp_path, release, http)
    for name in ("ffmpeg", "deno", "beatportdl"):
        path = await tools.ensure(name)
        assert path == tmp_path / "tools" / name / "v1.0.0" / host.exe(name)
        assert path.is_file()
    assert all(route.call_count == 1 for route in routes.values())

    ffmpeg_dir = tmp_path / "tools" / "ffmpeg" / "v1.0.0"
    names = sorted(p.name for p in ffmpeg_dir.iterdir())
    assert names == sorted(["LICENSE.txt", MANIFEST_FILE, host.exe("ffmpeg"), host.exe("ffprobe")])
    manifest = json.loads((ffmpeg_dir / MANIFEST_FILE).read_text("utf-8"))
    assert manifest["tool"] == "ffmpeg"
    assert manifest["version"] == "v1.0.0"
    assert manifest["platform"] == host.key
    assert manifest["url"] == release.url("ffmpeg")
    assert manifest["sha256"] == sha(release.bodies[release.url("ffmpeg")])
    assert manifest["installed_at"].endswith("+00:00")
    assert manifest["executables"] == [host.exe("ffmpeg"), host.exe("ffprobe")]
    exe_bytes = (ffmpeg_dir / host.exe("ffmpeg")).read_bytes()
    assert manifest["files"][host.exe("ffmpeg")] == {
        "size": len(exe_bytes),
        "sha256": sha(exe_bytes),
    }

    raw = tmp_path / "tools" / "beatportdl" / "v1.0.0" / host.exe("beatportdl")
    assert raw.read_bytes() == release.bodies[release.url("beatportdl")]
    assert leftovers(tmp_path / "tools") == []
    assert await tools.verify("ffmpeg")


async def test_configured_path_wins(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    put_exe(empty_path, "ffmpeg")
    put_exe(empty_path, "ffprobe")
    custom = put_exe(tmp_path / "custom", "my-ffmpeg")
    tools = manager(tmp_path, release, http, ffmpeg={"path": str(custom)})
    assert await tools.ensure("ffmpeg") == custom
    # A directory works too: the tool's own name inside it.
    named = put_exe(tmp_path / "custom2", "ffmpeg")
    tools = manager(tmp_path, release, http, ffmpeg={"path": str(named.parent)})
    assert await tools.ensure("ffmpeg") == named
    assert router.calls.call_count == 0


async def test_a_broken_configured_path_falls_through(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http, deno={"path": str(tmp_path / "nope" / "deno")})
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        path = await tools.ensure("deno")
    assert path == tmp_path / "tools" / "deno" / "v1.0.0" / "deno"
    assert "is not an executable file" in caplog.text


async def test_system_tool_wins_over_managed_unless_prefer_system_is_off(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    managed = await manager(tmp_path, release, http).install("deno")
    system = put_exe(empty_path, "deno")
    assert await manager(tmp_path, release, http).ensure("deno") == system
    tools = manager(tmp_path, release, http, prefer_system=False)
    assert await tools.ensure("deno") == managed.path
    assert router.calls.call_count == 1  # the install only


async def test_ffmpeg_on_path_needs_ffprobe_too(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    put_exe(empty_path, "ffmpeg")
    tools = manager(tmp_path, release, http)
    assert (await tools.ensure("ffmpeg")).parent == tmp_path / "tools" / "ffmpeg" / "v1.0.0"  # type: ignore[union-attr]
    put_exe(empty_path, "ffprobe")
    assert await tools.ensure("ffmpeg") == empty_path / "ffmpeg"


async def test_release_asset_name_on_path_counts_for_beatportdl(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    # The beatportdl resolver also accepts beatportdl-linux-amd64 on PATH.
    release = make_release(LINUX)
    serve(router, release)
    asset = put_exe(empty_path, "beatportdl-linux-amd64")
    tools = manager(tmp_path, release, http)
    assert await tools.ensure("beatportdl") == asset
    assert router.calls.call_count == 0


async def test_managed_dirs_on_path_are_not_system_tools(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http)
    await tools.ensure("deno")
    mgr.prepend_to_path(tools.bin_dirs())
    assert os.environ["PATH"].split(os.pathsep)[0] == str(tmp_path / "tools" / "deno" / "v1.0.0")
    (row,) = [r for r in tools.status() if r["name"] == "deno"]
    assert row["source"] == "managed" and row["verified"]


async def test_managed_install_is_used_without_network(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(WINDOWS)
    serve(router, release)
    await manager(tmp_path, release, http).install("ffmpeg")
    router.reset()
    offline = make_release(WINDOWS).with_body("ffmpeg", b"never served")
    tools = manager(tmp_path, offline, None)  # no client, no routes: any request fails
    path = await tools.ensure("ffmpeg")
    assert path == tmp_path / "tools" / "ffmpeg" / "v1.0.0" / "ffmpeg.exe"
    assert router.calls.call_count == 0
    await tools.aclose()


async def test_no_auto_download(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http, auto_download=False)
    assert await tools.ensure("ffmpeg") is None
    assert tools.path_for("ffmpeg") is None
    assert router.calls.call_count == 0
    result = await tools.install("ffmpeg")  # explicit installs still work
    assert result.changed and await tools.ensure("ffmpeg") == result.path


async def test_disabled_and_unknown_tools(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http, beatportdl={"enabled": False})
    assert await tools.ensure("beatportdl") is None
    with pytest.raises(ToolDisabled):
        await tools.install("beatportdl")
    with pytest.raises(ToolDisabled):
        await tools.update("beatportdl")
    with pytest.raises(ToolError, match="unknown tool 'vlc'"):
        await tools.ensure("vlc")
    assert router.calls.call_count == 0


# --------------------------------------------------------------------------------------
# Verification and failures
# --------------------------------------------------------------------------------------


async def test_sha256_mismatch_is_rejected_and_cleaned_up(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    release = make_release(LINUX).with_body("ffmpeg", b"tampered archive", fix_sha=False)
    serve(router, release)
    runner = FakeRunner()
    tools = manager(tmp_path, release, http, runner=runner, smoke_check=True)
    with pytest.raises(ToolChecksumError, match="SHA-256 mismatch"):
        await tools.install("ffmpeg")
    base = tmp_path / "tools"
    assert not any((base / "ffmpeg").glob("*")) if (base / "ffmpeg").exists() else True
    assert leftovers(base) == []
    assert runner.calls == []  # never run, never unpacked
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        assert await tools.ensure("ffmpeg") is None
    assert "SHA-256 mismatch" in caplog.text


async def test_failed_download_is_not_retried_by_ensure_until_retry_after(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    route = router.get(release.url("deno")).mock(return_value=httpx.Response(503))
    now = [1000.0]
    tools = manager(tmp_path, release, http, clock=lambda: now[0], retry_after_s=60)
    assert await tools.ensure("deno") is None
    assert await tools.ensure("deno") is None
    assert route.call_count == 1
    now[0] += 61
    route.mock(return_value=httpx.Response(200, content=release.bodies[release.url("deno")]))
    assert await tools.ensure("deno") is not None
    assert route.call_count == 2


async def test_http_and_network_errors(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    router.get(release.url("deno")).mock(return_value=httpx.Response(404))
    router.get(release.url("beatportdl")).mock(side_effect=httpx.ConnectError("refused"))
    tools = manager(tmp_path, release, http)
    with pytest.raises(ToolDownloadError, match="HTTP 404"):
        await tools.install("deno")
    with pytest.raises(ToolDownloadError, match="ConnectError"):
        await tools.install("beatportdl")
    assert leftovers(tmp_path / "tools") == []


async def test_download_timeout(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    body = release.bodies[release.url("deno")]
    router.get(release.url("deno")).mock(
        side_effect=lambda request: httpx.Response(200, content=chunked(body, 0.25, 16))
    )
    tools = manager(tmp_path, release, http, download_timeout_s=0.3)
    with pytest.raises(ToolDownloadError, match="timed out"):
        await tools.install("deno")
    assert leftovers(tmp_path / "tools") == []
    assert not (tmp_path / "tools" / "deno" / "v1.0.0").exists()


async def test_size_caps(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    body = release.bodies[release.url("deno")]
    # The pinned size alone is over the cap: no request at all.
    tools = manager(tmp_path, release, http, max_download_bytes=len(body) - 1)
    with pytest.raises(ToolTooLarge):
        await tools.install("deno")
    assert router.calls.call_count == 0
    # An unknown size: a Content-Length over the cap, or a body that keeps coming.
    unsized = dataclasses.replace(
        release.catalog["deno"],
        assets={
            LINUX.key: dataclasses.replace(release.catalog["deno"].assets[LINUX.key], size=None)
        },
    )
    catalog = {**release.catalog, "deno": unsized}
    unknown = Release(LINUX, "v1.0.0", catalog, release.bodies)
    route = router.get(release.url("deno")).mock(return_value=httpx.Response(200, content=body))
    tools = manager(tmp_path, unknown, http, max_download_bytes=len(body) - 1)
    with pytest.raises(ToolTooLarge):
        await tools.install("deno")
    route.mock(side_effect=lambda request: httpx.Response(200, content=chunked(body, 0)))
    with pytest.raises(ToolTooLarge, match="more than max_download_bytes"):
        await tools.install("deno")
    assert route.call_count == 2
    assert leftovers(tmp_path / "tools") == []
    # The unpacked size has its own cap (a zip bomb).
    route.mock(return_value=httpx.Response(200, content=body))
    tools = manager(tmp_path, release, http, max_extract_bytes=5)
    with pytest.raises(ToolTooLarge):
        await tools.install("deno")
    assert leftovers(tmp_path / "tools") == []


@pytest.mark.parametrize(
    "evil",
    [
        {"files": {"../escaped.txt": b"x"}},
        {"symlinks": {"link": "../../escaped"}},
    ],
    ids=["zip-slip", "symlink"],
)
async def test_unsafe_archive_is_rejected_whole(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    evil: dict[str, Any],
) -> None:
    # Correctly pinned (the SHA-256 matches), yet unsafe: nothing is installed.
    body = zip_bytes({"deno": b"fake deno", **evil.get("files", {})}, symlinks=evil.get("symlinks"))
    release = make_release(LINUX).with_body("deno", body)
    serve(router, release)
    tools = manager(tmp_path, release, http)
    with pytest.raises(UnsafeArchive):
        await tools.install("deno")
    assert not (tmp_path / "tools" / "deno" / "v1.0.0").exists()
    assert (
        not (tmp_path / "escaped.txt").exists()
        and not (tmp_path / "tools" / "escaped.txt").exists()
    )
    assert leftovers(tmp_path / "tools") == []


async def test_tar_traversal_is_rejected(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    top = "ffmpeg-v1.0.0-linux-amd64"
    body = tar_xz_bytes({f"{top}/bin/ffmpeg": b"a", f"{top}/bin/ffprobe": b"b", "../../evil": b"c"})
    release = release.with_body("ffmpeg", body)
    serve(router, release)
    with pytest.raises(UnsafeArchive):
        await manager(tmp_path, release, http).install("ffmpeg")
    assert not (tmp_path / "evil").exists()
    assert leftovers(tmp_path / "tools") == []


# --------------------------------------------------------------------------------------
# Idempotence, concurrency, updates
# --------------------------------------------------------------------------------------


async def test_ensure_and_install_are_idempotent(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    routes = serve(router, release)
    tools = manager(tmp_path, release, http)
    first = await tools.ensure("beatportdl")
    assert await tools.ensure("beatportdl") == first
    again = await tools.install("beatportdl")
    assert (again.path, again.changed) == (first, False)
    assert routes[release.url("beatportdl")].call_count == 1
    forced = await tools.install("beatportdl", force=True)
    assert forced.changed and forced.path == first and first.is_file()  # type: ignore[union-attr]
    assert routes[release.url("beatportdl")].call_count == 2
    assert leftovers(tmp_path / "tools") == []


async def test_concurrent_ensure_downloads_once(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(WINDOWS)
    body = release.bodies[release.url("ffmpeg")]
    route = router.get(release.url("ffmpeg")).mock(
        side_effect=lambda request: httpx.Response(200, content=chunked(body, 0.001, 4096))
    )
    tools = manager(tmp_path, release, http)
    paths = await asyncio.gather(*(tools.ensure("ffmpeg") for _ in range(6)))
    assert len(set(paths)) == 1 and paths[0] is not None
    assert route.call_count == 1


async def test_ensure_all_skips_deno_when_node_is_on_path(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
) -> None:
    release = make_release(LINUX)
    routes = serve(router, release)
    put_exe(empty_path, "node")
    tools = manager(tmp_path, release, http)
    result = await tools.ensure_all()
    assert set(result) == {"ffmpeg", "deno", "beatportdl"}
    assert result["deno"] is None and result["ffmpeg"] and result["beatportdl"]
    assert routes[release.url("deno")].call_count == 0
    (deno,) = [r for r in tools.status() if r["name"] == "deno"]
    assert deno["source"] == "missing" and deno["note"] == "node on PATH does the job"
    # Asked for by name, deno is installed anyway.
    assert await tools.ensure("deno") is not None
    assert await tools.ensure_all([]) == {}


async def test_update_to_a_newer_catalogue_version(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    old, new = make_release(LINUX, "v1.0.0"), make_release(LINUX, "v1.2.0")
    serve(router, old)
    serve(router, new)
    first = await manager(tmp_path, old, http).ensure("deno")
    tools = manager(tmp_path, new, http)
    # A newer pin does not make ensure() download: the managed version still serves.
    assert await tools.ensure("deno") == first
    (row,) = [r for r in tools.status() if r["name"] == "deno"]
    assert (row["version"], row["pinned_version"], row["update_available"]) == (
        "v1.0.0",
        "v1.2.0",
        True,
    )
    result = await tools.update("deno")
    assert result.changed and result.version == "v1.2.0"
    assert result.path.read_bytes() == b"fake deno v1.2.0"
    assert sorted(p.name for p in (tmp_path / "tools" / "deno").iterdir()) == ["v1.2.0"]
    assert await tools.ensure("deno") == result.path
    again = await tools.update("deno")
    assert not again.changed and again.path == result.path
    # An older catalogue (a hub downgrade) leaves the newer install alone.
    downgrade = await manager(tmp_path, old, http).update("deno")
    assert not downgrade.changed and downgrade.version == "v1.2.0"


async def test_update_installs_when_nothing_is_managed(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(ARM)
    serve(router, release)
    result = await manager(tmp_path, release, http, auto_download=False).update("beatportdl")
    assert result.changed and result.path.name == "beatportdl"


async def test_override_url_installs_that_build_only(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    await manager(tmp_path, release, http).install("deno")
    body = zip_bytes({"nested/deno": b"custom deno"})
    url = "https://mirror.test/deno-custom.zip"
    router.get(url).mock(return_value=httpx.Response(200, content=body))
    tools = manager(tmp_path, release, http, deno={"url": url, "sha256": sha(body)})
    path = await tools.ensure("deno")
    assert path == tmp_path / "tools" / "deno" / f"custom-{sha(body)[:12]}" / "deno"
    assert path.read_bytes() == b"custom deno"
    named = manager(
        tmp_path, release, http, deno={"url": url, "sha256": sha(body), "version": "v9.9.9"}
    )
    assert (await named.ensure("deno")).parent.name == "v9.9.9"  # type: ignore[union-attr]
    raw_ffmpeg = manager(
        tmp_path, release, http, ffmpeg={"url": "https://mirror.test/ffmpeg", "sha256": "ab" * 32}
    )
    with pytest.raises(ToolError, match="single-file download"):
        await raw_ffmpeg.install("ffmpeg")


async def test_half_installs_are_ignored_and_replaced(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    broken = put_exe(tmp_path / "tools" / "deno" / "v1.0.0", "deno", b"half written")
    stale = tmp_path / "tools" / ".tmp" / "deno-old.download"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"x")
    os.utime(stale, (1_000_000, 1_000_000))
    fresh_other = tmp_path / "tools" / ".tmp" / "ffmpeg-busy.download"
    fresh_other.write_bytes(b"y")
    tools = manager(tmp_path, release, http)
    assert tools.path_for("deno") is None  # no manifest: not an install
    path = await tools.ensure("deno")
    assert path == broken and path.read_bytes() == b"fake deno v1.0.0"
    assert not stale.exists() and fresh_other.exists()


async def test_tampered_install_is_detected(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http)
    path = await tools.ensure("deno")
    assert path is not None and await tools.verify("deno")
    original = path.read_bytes()
    path.write_bytes(b"X" * len(original))  # same size: only a re-hash notices
    assert tools.path_for("deno") == path and not await tools.verify("deno")
    path.write_bytes(b"shorter")  # a size change invalidates the install outright
    assert tools.path_for("deno") is None
    (row,) = [r for r in tools.status() if r["name"] == "deno"]
    assert row["source"] == "missing" and not row["verified"]


async def test_install_for_another_platform_is_ignored(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    linux = make_release(LINUX)
    serve(router, linux)
    await manager(tmp_path, linux, http).install("beatportdl")
    arm = make_release(ARM)
    assert manager(tmp_path, arm, http).path_for("beatportdl") is None


# --------------------------------------------------------------------------------------
# Platforms: names, chmod, unsupported machines
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize("host", [WINDOWS, LINUX, ARM], ids=["windows", "linux", "arm64"])
async def test_executable_names_and_chmod(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    host: HostPlatform,
) -> None:
    release = make_release(host)
    serve(router, release)
    chmods: list[tuple[str, int]] = []
    real_chmod = os.chmod

    def record(path: Any, mode: int, *args: Any, **kwargs: Any) -> None:
        chmods.append((Path(path).name, mode))
        real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", record)
    tools = manager(tmp_path, release, http)
    await tools.ensure("ffmpeg")
    await tools.ensure("beatportdl")
    suffix = ".exe" if host.windows else ""
    ffmpeg_dir = tmp_path / "tools" / "ffmpeg" / "v1.0.0"
    assert (ffmpeg_dir / f"ffmpeg{suffix}").is_file()
    assert (ffmpeg_dir / f"ffprobe{suffix}").is_file()
    assert (tmp_path / "tools" / "beatportdl" / "v1.0.0" / f"beatportdl{suffix}").is_file()
    if host.windows:
        assert chmods == []
    else:
        assert sorted(chmods) == [("beatportdl", 0o755), ("ffmpeg", 0o755), ("ffprobe", 0o755)]


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
async def test_installed_executables_are_executable_on_posix(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    path = await manager(tmp_path, release, http).ensure("beatportdl")
    assert path is not None and path.stat().st_mode & 0o111 == 0o111


async def test_unsupported_platform(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pi32 = HostPlatform("linux", "armv7l")
    tools = ToolManager(tmp_path / "tools", settings=settings(), http=http, log=LOG, platform=pi32)
    with pytest.raises(UnsupportedPlatform, match=r"no pinned ffmpeg build for linux-armv7l"):
        await tools.install("ffmpeg")
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        assert await tools.ensure("deno") is None
    assert "linux-armv7l" in caplog.text
    rows = {r["name"]: r for r in tools.status()}
    assert rows["ffmpeg"]["source"] == "missing"
    assert "[tools.ffmpeg] path" in rows["ffmpeg"]["note"]
    # A tool on PATH still works there.
    put_exe(empty_path, "deno")
    assert await tools.ensure("deno") == empty_path / "deno"
    assert router.calls.call_count == 0


async def test_installs_a_tar_gz_build(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    # cloudflared's macOS builds: a .tgz holding the executable at its root.
    mac = HostPlatform("darwin", "arm64")
    body = tar_gz_bytes({"cloudflared": b"fake cloudflared"})
    url = f"{BASE_URL}/v1.0.0/cloudflared-darwin-arm64.tgz"
    router.get(url).mock(return_value=httpx.Response(200, content=body))
    asset = Asset(
        url=url,
        sha256=sha(body),
        archive="tar.gz",
        size=len(body),
        members={"cloudflared": "cloudflared"},
    )
    catalog = {
        "cloudflared": dataclasses.replace(
            CATALOG["cloudflared"], version="v1.0.0", assets={mac.key: asset}
        )
    }
    runner = FakeRunner(output="cloudflared version 1.0.0 (built 2026-12-08)")
    tools = ToolManager(
        tmp_path / "tools",
        settings=settings(smoke_check=True),
        http=http,
        log=LOG,
        platform=mac,
        catalog=catalog,
        runner=runner,
    )
    path = await tools.ensure("cloudflared")
    assert path == tmp_path / "tools" / "cloudflared" / "v1.0.0" / "cloudflared"
    assert path.read_bytes() == b"fake cloudflared"
    assert [argv[1:] for argv, _, _ in runner.calls] == [["--version"]]


# --------------------------------------------------------------------------------------
# Smoke check
# --------------------------------------------------------------------------------------


async def test_smoke_check_runs_verified_files_only(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(WINDOWS)
    serve(router, release)
    runner = FakeRunner()
    tools = manager(tmp_path, release, http, runner=runner, smoke_check=True, smoke_timeout_s=7)
    for name in ("ffmpeg", "deno", "beatportdl"):
        assert await tools.ensure(name) is not None
    argvs = [(Path(argv[0]).name, argv[1:], timeout) for argv, timeout, _ in runner.calls]
    # beatportdl is never run: its first run is an interactive login.
    assert argvs == [("ffmpeg.exe", ["-version"], 7), ("deno.exe", ["--version"], 7)]
    for _, _, cwd in runner.calls:
        assert cwd is not None and cwd.name.startswith(".staging-")  # before the commit


@pytest.mark.parametrize(
    "runner",
    [
        FakeRunner(code=1, output="cannot execute binary file"),
        FakeRunner(code=0, output="something else entirely"),
        FakeRunner(exc=TimeoutError()),
        FakeRunner(exc=OSError(8, "Exec format error")),
    ],
    ids=["exit-1", "wrong-output", "timeout", "exec-format"],
)
async def test_failed_smoke_check_installs_nothing(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    runner: FakeRunner,
) -> None:
    release = make_release(ARM)
    serve(router, release)
    tools = manager(tmp_path, release, http, runner=runner, smoke_check=True)
    with pytest.raises(SmokeCheckFailed):
        await tools.install("ffmpeg")
    assert not (tmp_path / "tools" / "ffmpeg" / "v1.0.0").exists()
    assert leftovers(tmp_path / "tools") == []


@pytest.mark.skipif(os.name == "nt", reason="runs a shell script")
async def test_real_smoke_check_on_posix(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    top = "ffmpeg-v1.0.0-linux-amd64"
    script = b"#!/bin/sh\necho 'ffmpeg version 9.0-fake'\n"
    body = tar_xz_bytes({f"{top}/bin/ffmpeg": script, f"{top}/bin/ffprobe": script})
    release = release.with_body("ffmpeg", body)
    serve(router, release)
    tools = ToolManager(
        tmp_path / "tools",
        settings=settings(smoke_check=True),
        http=http,
        log=LOG,
        platform=LINUX,
        catalog=release.catalog,
    )
    assert await tools.ensure("ffmpeg") is not None


async def test_run_program() -> None:
    code, output = await run_program([sys.executable, "-c", "print('ffmpeg version 1')"], 30, None)
    assert code == 0 and "ffmpeg version 1" in output
    code, _ = await run_program([sys.executable, "-c", "raise SystemExit(3)"], 30, None)
    assert code == 3
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        await run_program([sys.executable, "-c", "import time; time.sleep(30)"], 0.5, None)
    assert time.monotonic() - started < 10


# --------------------------------------------------------------------------------------
# status(), bin_dirs(), the CLI helper
# --------------------------------------------------------------------------------------


async def test_status_and_bin_dirs(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(WINDOWS)
    serve(router, release)
    configured = put_exe(tmp_path / "opt" / "bp", "beatportdl.exe")
    put_exe(empty_path, "node.exe")
    tools = manager(tmp_path, release, http, beatportdl={"path": str(configured)})
    rows = {r["name"]: r for r in tools.status()}
    assert [r["name"] for r in tools.status()] == ["ffmpeg", "deno", "beatportdl"]
    assert rows["ffmpeg"] == {
        "name": "ffmpeg",
        "version": None,
        "path": None,
        "source": "missing",
        "verified": False,
        "enabled": True,
        "pinned_version": "v1.0.0",
        "update_available": False,
        "note": "downloaded on demand",
    }
    assert rows["beatportdl"]["source"] == "configured"
    assert rows["beatportdl"]["path"] == str(configured)
    assert tools.bin_dirs() == [configured.parent]

    await tools.ensure("ffmpeg")
    rows = {r["name"]: r for r in tools.status()}
    assert rows["ffmpeg"]["source"] == "managed"
    assert rows["ffmpeg"]["version"] == "v1.0.0" and rows["ffmpeg"]["verified"]
    assert rows["deno"]["note"] == "node.exe on PATH does the job"
    ffmpeg_dir = tmp_path / "tools" / "ffmpeg" / "v1.0.0"
    assert tools.bin_dirs() == [ffmpeg_dir, configured.parent]
    assert tools.path_for("ffmpeg") == ffmpeg_dir / "ffmpeg.exe"

    # A system tool needs no PATH change; a configured file with another name cannot be
    # found by name, so its directory is not added either.
    put_exe(empty_path, "deno.exe")
    odd = put_exe(tmp_path / "opt" / "x", "beatportdl-custom.exe")
    tools = manager(tmp_path, release, http, beatportdl={"path": str(odd)})
    assert tools.bin_dirs() == [ffmpeg_dir]
    rows = {r["name"]: r for r in tools.status()}
    assert rows["deno"]["source"] == "system" and not rows["deno"]["verified"]

    disabled = manager(tmp_path, release, http, ffmpeg={"enabled": False})
    rows = {r["name"]: r for r in disabled.status()}
    assert (rows["ffmpeg"]["enabled"], rows["ffmpeg"]["path"]) == (False, None)
    assert rows["ffmpeg"]["note"] == "disabled in [tools]"
    assert disabled.bin_dirs() == []
    assert disabled.path_for("ffmpeg") is None
    assert router.calls.call_count == 1


async def test_tools_command(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX).with_body("beatportdl", b"bad", fix_sha=False)
    serve(router, release)
    tools = manager(tmp_path, release, http)
    lines: list[str] = []
    assert await tools_command(tools, "install", ["deno"], out=lines.append) == 0
    assert lines == [f"deno v1.0.0: installed ({tmp_path / 'tools' / 'deno' / 'v1.0.0' / 'deno'})"]
    lines.clear()
    assert await tools_command(tools, "update", out=lines.append) == 1  # beatportdl fails
    assert lines[0].startswith("ffmpeg v1.0.0: installed")
    assert lines[1].startswith("deno v1.0.0: up to date")
    assert lines[2].startswith("beatportdl: failed: ") and "SHA-256 mismatch" in lines[2]
    lines.clear()
    assert await tools_command(tools, "status", ["deno"], out=lines.append) == 0
    table = lines[0].splitlines()
    assert table[0].split() == ["tool", "source", "version", "pinned", "path"]
    assert len(table) == 2 and table[1].split()[:4] == ["deno", "managed", "v1.0.0", "v1.0.0"]


def test_format_status_marks_updates_and_notes() -> None:
    text = format_status(
        [
            {
                "name": "deno",
                "version": "v1",
                "path": "/x/deno",
                "source": "managed",
                "verified": True,
                "enabled": True,
                "pinned_version": "v2",
                "update_available": True,
                "note": None,
            },
            {
                "name": "ffmpeg",
                "version": None,
                "path": None,
                "source": "missing",
                "verified": False,
                "enabled": False,
                "pinned_version": "n9",
                "update_available": False,
                "note": "disabled in [tools]",
            },
        ]
    )
    assert "v1 (update available)" in text
    assert "disabled" in text.splitlines()[2] and "[disabled in [tools]]" in text


async def test_own_http_client_and_published_checksum(
    tmp_path: Path, router: respx.MockRouter, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    asset = dataclasses.replace(
        release.catalog["deno"].assets[LINUX.key],
        checksum_url=release.url("deno") + ".sha256sum",
    )
    catalog = {
        **release.catalog,
        "deno": dataclasses.replace(release.catalog["deno"], assets={LINUX.key: asset}),
    }
    digest = asset.sha256
    router.get(asset.checksum_url).mock(
        return_value=httpx.Response(200, text=f"{digest}  deno-linux-amd64.zip\n")
    )
    tools = ToolManager(
        tmp_path / "tools", settings=settings(), log=LOG, platform=LINUX, catalog=catalog
    )
    try:
        assert await tools.published_sha256("deno") == digest
        assert await tools.published_sha256("beatportdl") is None  # publishes none
        assert await tools.ensure("deno") is not None
    finally:
        await tools.aclose()


# --------------------------------------------------------------------------------------
# Live: the real pinned deno for this machine
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_download_of_the_pinned_deno(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    tools = ToolManager(
        tmp_path / "tools",
        settings=ToolsSettings(smoke_check=True, smoke_timeout_s=120),
        log=LOG,
    )
    try:
        assert await tools.published_sha256("deno") == tools.plan("deno").sha256
        path = await tools.ensure("deno")
        assert path is not None, "see the log for why the download failed"
        manifest = json.loads((path.parent / MANIFEST_FILE).read_text("utf-8"))
        assert manifest["sha256"] == CATALOG["deno"].asset_for(tools.host).sha256
        assert await tools.verify("deno")
        assert next(r for r in tools.status() if r["name"] == "deno")["source"] == "managed"
    finally:
        await tools.aclose()


@pytest.mark.live
async def test_live_published_checksums_match_the_catalogue(tmp_path: Path) -> None:
    for host in (WINDOWS, LINUX, ARM):
        tools = ToolManager(tmp_path, settings=ToolsSettings(), log=LOG, platform=host)
        try:
            for name in ("ffmpeg", "deno"):
                assert await tools.published_sha256(name) == tools.plan(name).sha256, (
                    name,
                    host.key,
                )
        finally:
            await tools.aclose()


async def test_os_errors_during_install_back_off_and_never_sink_ensure_all(
    tmp_path: Path,
    router: respx.MockRouter,
    http: httpx.AsyncClient,
    empty_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = make_release(LINUX)
    routes = serve(router, release)
    tools = manager(tmp_path, release, http)
    real_commit = tools._commit

    def commit(staging: Path, target: Path, name: str, *args: Any) -> None:
        if name == "ffmpeg":
            raise PermissionError(13, "Permission denied")
        real_commit(staging, target, name, *args)

    monkeypatch.setattr(tools, "_commit", commit)
    result = await tools.ensure_all()
    assert result["ffmpeg"] is None and result["deno"] and result["beatportdl"]
    # Backed off like any other failure: no second download.
    assert await tools.ensure("ffmpeg") is None
    assert routes[release.url("ffmpeg")].call_count == 1
    with pytest.raises(ToolError):
        await tools.install("ffmpeg")
    assert not leftovers(tmp_path)


async def test_commit_keeps_an_identical_build_finished_by_another_process(
    tmp_path: Path, router: respx.MockRouter, http: httpx.AsyncClient, empty_path: Path
) -> None:
    release = make_release(LINUX)
    serve(router, release)
    tools = manager(tmp_path, release, http)
    first = await tools.install("deno")
    marker = first.path.parent / "in-use"
    marker.write_text("x")
    plan = tools.plan("deno")
    staging = tmp_path / "staging"
    staging.mkdir()
    tools._commit(staging, first.path.parent, "deno", plan.sha256, False)
    assert marker.exists() and staging.exists()
