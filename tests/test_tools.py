"""hub/tools/catalog.py and the archive and PATH helpers of hub/tools/manager.py.

The manager's behaviour (lookup order, downloads, installs) is in test_tools_manager.py.
"""

from __future__ import annotations

import io
import os
import re
import stat
import sys
import tarfile
import zipfile
from pathlib import Path
from typing import Literal

import pytest
from pydantic import ValidationError

from hub.tools import catalog as cat
from hub.tools.catalog import (
    CATALOG,
    VERSION_RE,
    HostPlatform,
    UnsupportedPlatform,
    archive_type_for,
    detect_platform,
    is_newer,
    parse_checksums,
    version_key,
)
from hub.tools.manager import (
    ToolOverride,
    ToolsSettings,
    ToolTooLarge,
    UnsafeArchive,
    extract_members,
    find_on_path,
    link_escapes,
    member_parts,
    prepend_to_path,
)

CHECKSUMS = Path(__file__).parent / "fixtures" / "tools" / "checksums"
REQUIRED_PLATFORMS = ("windows-amd64", "linux-amd64", "linux-arm64")
WINDOWS = HostPlatform("windows", "amd64")
LINUX = HostPlatform("linux", "amd64")


# --------------------------------------------------------------------------------------
# The catalogue
# --------------------------------------------------------------------------------------


def test_catalogue_has_the_four_tools() -> None:
    assert set(CATALOG) == {"ffmpeg", "deno", "beatportdl", "cloudflared"}
    assert CATALOG["ffmpeg"].executables == ("ffmpeg", "ffprobe")
    assert CATALOG["deno"].alternatives == ("node",)
    # beatportdl's first run is an interactive setup and login: never smoke-run it.
    assert CATALOG["beatportdl"].smoke_args is None
    assert CATALOG["ffmpeg"].smoke_args == ("-version",)
    assert CATALOG["deno"].smoke_args == ("--version",)
    assert CATALOG["cloudflared"].smoke_args == ("--version",)


PINNED_ON = {"cloudflared": "2026-12-08"}


@pytest.mark.parametrize("name", sorted(CATALOG))
def test_catalogue_entries_are_complete(name: str) -> None:
    spec = CATALOG[name]
    assert VERSION_RE.fullmatch(spec.version)
    assert version_key(spec.version) is not None
    assert spec.api_url.startswith("https://api.github.com/repos/")
    assert spec.pinned_on == PINNED_ON.get(name, "2026-10-25")
    for key in REQUIRED_PLATFORMS:
        assert key in spec.assets, f"{name} has no {key} build"
    for key, asset in spec.assets.items():
        windows = key.startswith("windows")
        assert asset.url.startswith("https://github.com/"), asset.url
        assert re.fullmatch(r"[0-9a-f]{64}", asset.sha256)
        assert archive_type_for(asset.url) == asset.archive
        assert asset.size and asset.size > 1_000_000
        exe_names = {f"{e}.exe" if windows else e for e in spec.executables}
        assert set(asset.members) == exe_names, (name, key)
        for exe, member in asset.members.items():
            if asset.archive == "raw":
                assert member == asset.url.rsplit("/", 1)[-1]
            else:
                assert member.rsplit("/", 1)[-1] == exe
                assert member_parts(member)  # a safe relative path


def test_catalogue_has_no_duplicate_digests() -> None:
    digests = [a.sha256 for spec in CATALOG.values() for a in spec.assets.values()]
    assert len(digests) == len(set(digests))


def test_ffmpeg_pin_is_a_durable_month_end_build() -> None:
    # BtbN keeps the last build of each month for two years, daily builds for 14 days.
    for asset in CATALOG["ffmpeg"].assets.values():
        tag = asset.url.split("/releases/download/", 1)[1].split("/", 1)[0]
        assert tag == "autobuild-2026-09-30-13-08"
        assert "-gpl-9.0." in asset.url and "shared" not in asset.url
        assert asset.extras == {
            "LICENSE.txt": asset.members[next(iter(asset.members))].split("/")[0] + "/LICENSE.txt"
        }


def test_deno_pins_match_the_published_sha256sum_files() -> None:
    targets = {
        "windows-amd64": "x86_64-pc-windows-msvc",
        "linux-amd64": "x86_64-unknown-linux-gnu",
        "linux-arm64": "aarch64-unknown-linux-gnu",
        "darwin-amd64": "x86_64-apple-darwin",
        "darwin-arm64": "aarch64-apple-darwin",
    }
    for key, target in targets.items():
        asset = CATALOG["deno"].assets[key]
        filename = f"deno-{target}.zip"
        assert asset.url.endswith("/" + filename)
        assert asset.checksum_url == asset.url + ".sha256sum"
        text = (CHECKSUMS / f"{filename}.sha256sum").read_bytes().decode("utf-8")
        assert parse_checksums(text, filename) == asset.sha256, key


def test_ffmpeg_pins_match_btbns_checksums_file() -> None:
    text = (CHECKSUMS / "btbn-autobuild-2026-09-30-13-08.checksums.sha256").read_text("utf-8")
    for key, asset in CATALOG["ffmpeg"].assets.items():
        filename = asset.url.rsplit("/", 1)[-1]
        assert parse_checksums(text, filename) == asset.sha256, key
        assert asset.checksum_url is not None and asset.checksum_url.endswith("checksums.sha256")


def test_beatportdl_pins() -> None:
    spec = CATALOG["beatportdl"]
    assert spec.version == "v1.0.7"
    assert {k: a.archive for k, a in spec.assets.items()} == dict.fromkeys(spec.assets, "raw")
    assert spec.assets["windows-amd64"].members == {
        "beatportdl.exe": "beatportdl-windows-amd64.exe"
    }
    assert spec.assets["linux-arm64"].members == {"beatportdl": "beatportdl-linux-arm64"}
    assert spec.assets["linux-arm64"].sha256 == (
        "c7c94bab601e92e6ef81a165af61a0fd48c84b083e4284df8b458cbfd64ac746"
    )


def test_cloudflared_pins() -> None:
    spec = CATALOG["cloudflared"]
    assert spec.version == "2026.12.0"
    assert spec.smoke_expect == "cloudflared version"
    base = "https://github.com/cloudflare/cloudflared/releases/download/2026.12.0/"
    assert {k: a.url.removeprefix(base) for k, a in spec.assets.items()} == {
        "windows-amd64": "cloudflared-windows-amd64.exe",
        "linux-amd64": "cloudflared-linux-amd64",
        "linux-arm64": "cloudflared-linux-arm64",
        "darwin-amd64": "cloudflared-darwin-amd64.tgz",
        "darwin-arm64": "cloudflared-darwin-arm64.tgz",
    }
    windows = spec.assets["windows-amd64"]
    assert windows.members == {"cloudflared.exe": "cloudflared-windows-amd64.exe"}
    assert (windows.archive, windows.size) == ("raw", 55_584_112)
    assert windows.sha256 == "d0e5ea55d46d0d28e5b55029f5a960b08751594634eb75e43652aeeb0082bcba"
    for key in ("darwin-amd64", "darwin-arm64"):
        assert spec.assets[key].archive == "tar.gz"
        assert spec.assets[key].members == {"cloudflared": "cloudflared"}
    # GitHub's digests, not the release notes' (they differ for the macOS tarballs).
    assert spec.assets["darwin-arm64"].sha256 == (
        "898c3fbb9660b56c1badc03e9cb978e9c503c206dc9ce611126da681de726d60"
    )
    # Windows on Arm runs the x64 build.
    assert spec.asset_for(HostPlatform("windows", "arm64")) is windows


# --------------------------------------------------------------------------------------
# Checksum files, versions, archive types
# --------------------------------------------------------------------------------------

DIGEST = "ab" * 32


@pytest.mark.parametrize(
    ("text", "filename", "expected"),
    [
        (f"{DIGEST}  tool.zip\n", "tool.zip", DIGEST),
        (f"{DIGEST} *tool.zip\n", "tool.zip", DIGEST),
        (f"{'cd' * 32}  other.zip\n{DIGEST}  tool.zip\n", "tool.zip", DIGEST),
        (f"{'cd' * 32}  other.zip\n", "tool.zip", None),
        (f"{DIGEST.upper()}\n", "anything", DIGEST),  # a single bare hash
        (f"{DIGEST}\n{'cd' * 32}\n", "anything", None),  # several bare hashes: ambiguous
        (
            "\r\nAlgorithm : SHA256\r\nHash      : "
            + DIGEST.upper()
            + "\r\nPath      : C:\\a\\b\\tool.zip\r\n\r\n",
            "tool.zip",
            DIGEST,
        ),
        (
            "Algorithm : SHA256\nHash : " + DIGEST + "\nPath : C:\\a\\other.zip\n",
            "tool.zip",
            None,
        ),
        ("not a checksum file", "tool.zip", None),
    ],
)
def test_parse_checksums(text: str, filename: str, expected: str | None) -> None:
    assert parse_checksums(text, filename) == expected


@pytest.mark.parametrize(
    ("version", "key"),
    [
        ("v1.0.7", (1, 0, 7, 0, 0)),
        ("2.9.8", (2, 9, 8, 0, 0)),
        ("n9.0.2-17-g2a571b6068", (9, 0, 2, 0, 17)),
        ("n9.0.2", (9, 0, 2, 0, 0)),
        ("custom-abcdef012345", None),
        ("latest", None),
    ],
)
def test_version_key(version: str, key: tuple[int, ...] | None) -> None:
    assert version_key(version) == key


def test_is_newer() -> None:
    assert is_newer("v2.9.8", "v2.9.7")
    assert is_newer("v2.10.0", "v2.9.8")  # numeric, not lexical
    assert not is_newer("v2.9.7", "v2.9.8")
    assert not is_newer("v2.9.8", "v2.9.8")
    assert is_newer("n9.0.2-18-gaaaaaaa", "n9.0.2-17-g2a571b6068")
    assert is_newer("custom-1", "v2.9.8")  # an explicit, uncomparable version wins
    assert is_newer("v2.9.8", "custom-1")


@pytest.mark.parametrize(
    ("url", "kind"),
    [
        ("https://x.test/a/tool.zip", "zip"),
        ("https://x.test/a/tool.ZIP?token=1", "zip"),
        ("https://x.test/a/tool.tar.xz", "tar.xz"),
        ("https://x.test/a/tool.txz#frag", "tar.xz"),
        ("https://x.test/a/tool.tgz", "tar.gz"),
        ("https://x.test/a/tool.tar.gz?x=1", "tar.gz"),
        ("https://x.test/a/tool-linux-arm64", "raw"),
        ("https://x.test/a/tool.exe", "raw"),
    ],
)
def test_archive_type_for(url: str, kind: str) -> None:
    assert archive_type_for(url) == kind


# --------------------------------------------------------------------------------------
# Platform detection
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sys_platform", "machine", "bits", "key"),
    [
        ("win32", "AMD64", 64, "windows-amd64"),
        ("win32", "ARM64", 64, "windows-arm64"),
        ("linux", "x86_64", 64, "linux-amd64"),
        ("linux", "aarch64", 64, "linux-arm64"),  # Raspberry Pi OS 64-bit
        ("linux", "arm64", 64, "linux-arm64"),
        ("linux", "aarch64", 32, "linux-armv7l"),  # 64-bit kernel, 32-bit user land
        ("linux", "armv7l", 32, "linux-armv7l"),
        ("darwin", "arm64", 64, "darwin-arm64"),
        ("darwin", "x86_64", 64, "darwin-amd64"),
        ("freebsd14", "amd64", 64, "freebsd14-amd64"),
    ],
)
def test_detect_platform(sys_platform: str, machine: str, bits: int, key: str) -> None:
    host = detect_platform(sys_platform=sys_platform, machine=machine, pointer_bits=bits)
    assert host.key == key
    assert host.windows == key.startswith("windows")


def test_detect_platform_reads_platform_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cat._platform, "machine", lambda: "aarch64")
    monkeypatch.setattr(cat.sys, "platform", "linux")
    monkeypatch.setattr(cat.struct, "calcsize", lambda fmt: 8)
    assert detect_platform().key == "linux-arm64"
    monkeypatch.setattr(cat._platform, "machine", lambda: "AMD64")
    monkeypatch.setattr(cat.sys, "platform", "win32")
    assert detect_platform().key == "windows-amd64"


def test_detect_platform_on_this_machine() -> None:
    host = detect_platform()
    assert host.windows == (sys.platform == "win32")


def test_host_executable_names() -> None:
    assert WINDOWS.exe("ffmpeg") == "ffmpeg.exe"
    assert LINUX.exe("ffmpeg") == "ffmpeg"


def test_asset_for_and_unsupported_platforms() -> None:
    ffmpeg = CATALOG["ffmpeg"]
    assert ffmpeg.asset_for(HostPlatform("linux", "arm64")).url.endswith(
        "-linuxarm64-gpl-9.0.tar.xz"
    )
    # Windows on Arm runs the x64 build.
    assert ffmpeg.asset_for(HostPlatform("windows", "arm64")) is ffmpeg.assets["windows-amd64"]
    with pytest.raises(UnsupportedPlatform, match=r"linux-armv7l.*\[tools\.ffmpeg\] path"):
        ffmpeg.asset_for(HostPlatform("linux", "armv7l"))
    with pytest.raises(UnsupportedPlatform, match="darwin-arm64"):
        ffmpeg.asset_for(HostPlatform("darwin", "arm64"))  # BtbN has no macOS builds
    assert CATALOG["deno"].asset_for(HostPlatform("darwin", "arm64")).archive == "zip"


# --------------------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------------------


def test_settings_defaults() -> None:
    settings = ToolsSettings()
    assert settings.auto_download and settings.prefer_system and settings.smoke_check
    assert settings.tool("ffmpeg") == ToolOverride()
    assert settings.tool("unknown") == ToolOverride()
    assert settings.max_download_bytes > CATALOG["ffmpeg"].assets["windows-amd64"].size  # type: ignore[operator]


def test_settings_from_toml_shape() -> None:
    settings = ToolsSettings.model_validate(
        {
            "auto_download": False,
            "ffmpeg": {"path": "/opt/ffmpeg/bin/ffmpeg"},
            "deno": {"enabled": False},
            "beatportdl": {
                "url": "https://example.com/beatportdl-linux-arm64",
                "sha256": "SHA256:" + "AB" * 32,
                "version": "v1.0.8",
            },
        }
    )
    assert settings.ffmpeg.path == Path("/opt/ffmpeg/bin/ffmpeg")
    assert not settings.deno.enabled
    assert settings.beatportdl.sha256 == "ab" * 32


@pytest.mark.parametrize(
    "table",
    [
        {"url": "https://example.com/x.zip"},  # no sha256
        {"sha256": "ab" * 32},  # no url
        {"version": "v2"},  # a version alone cannot change the pinned URL
        {"url": "http://example.com/x.zip", "sha256": "ab" * 32},  # not https
        {"url": "ftp://example.com/x.zip", "sha256": "ab" * 32},
        {"url": "https://example.com/x.zip", "sha256": "xyz"},
        {"url": "https://example.com/x.zip", "sha256": "ab" * 32, "version": "../up"},
        {"surprise": 1},
    ],
)
def test_override_validation(table: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ToolOverride.model_validate(table)


def test_override_blank_values_and_loopback_http() -> None:
    assert ToolOverride.model_validate({"path": " ", "url": "", "sha256": ""}) == ToolOverride()
    local = ToolOverride(url="http://127.0.0.1:8123/x.zip", sha256="ab" * 32)
    assert local.url == "http://127.0.0.1:8123/x.zip"
    with pytest.raises(ValidationError):
        ToolsSettings.model_validate({"ffmpeg": {"path": "x"}, "typo": True})


# --------------------------------------------------------------------------------------
# Archive safety
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    ["/etc/passwd", "\\evil.exe", "C:/Windows/evil.exe", "c:evil", "a/../../evil", "..", "a/b:c"],
)
def test_member_parts_rejects_unsafe_names(name: str) -> None:
    with pytest.raises(UnsafeArchive):
        member_parts(name)


def test_member_parts_normalises() -> None:
    assert member_parts("./a//b\\c.exe") == ("a", "b", "c.exe")
    assert member_parts("dir/") == ("dir",)


@pytest.mark.parametrize(
    ("parts", "target", "hard", "escapes"),
    [
        (("top", "bin", "ffmpeg"), "ffmpeg-real", False, False),
        (("top", "bin", "ffmpeg"), "../lib/x", False, False),
        (("top", "bin", "ffmpeg"), "../../../etc/passwd", False, True),
        (("top", "bin", "ffmpeg"), "/etc/passwd", False, True),
        (("top", "bin", "ffmpeg"), "C:\\Windows\\x", False, True),
        (("top", "bin", "ffmpeg"), "", False, True),
        (("top", "link"), "top/bin/ffmpeg", True, False),
        (("top", "link"), "../outside", True, True),
    ],
)
def test_link_escapes(parts: tuple[str, ...], target: str, hard: bool, escapes: bool) -> None:
    assert link_escapes(parts, target, hard=hard) is escapes


def make_zip(
    path: Path,
    files: dict[str, bytes],
    *,
    symlinks: dict[str, str] | None = None,
    dirs: tuple[str, ...] = (),
) -> Path:
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for d in dirs:
            zf.writestr(zipfile.ZipInfo(d.rstrip("/") + "/"), b"")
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
    return path


def make_tar_xz(
    path: Path,
    files: dict[str, bytes],
    *,
    symlinks: dict[str, str] | None = None,
    hardlinks: dict[str, str] | None = None,
    devices: tuple[str, ...] = (),
    dirs: tuple[str, ...] = (),
    mode: Literal["w:xz", "w:gz"] = "w:xz",
) -> Path:
    with tarfile.open(path, mode) as tf:
        for d in dirs:
            info = tarfile.TarInfo(d)
            info.type, info.mode = tarfile.DIRTYPE, 0o755
            tf.addfile(info)
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), 0o755
            tf.addfile(info, io.BytesIO(data))
        for name, target in (symlinks or {}).items():
            info = tarfile.TarInfo(name)
            info.type, info.linkname = tarfile.SYMTYPE, target
            tf.addfile(info)
        for name, target in (hardlinks or {}).items():
            info = tarfile.TarInfo(name)
            info.type, info.linkname = tarfile.LNKTYPE, target
            tf.addfile(info)
        for name in devices:
            info = tarfile.TarInfo(name)
            info.type = tarfile.CHRTYPE
            tf.addfile(info)
    return path


FF = {"ffmpeg": "top/bin/ffmpeg", "ffprobe": "top/bin/ffprobe"}
FF_FILES = {
    "top/bin/ffmpeg": b"ffmpeg-bytes",
    "top/bin/ffprobe": b"ffprobe-bytes",
    "top/bin/ffplay": b"ffplay-bytes",
    "top/LICENSE.txt": b"GPL",
    "top/doc/ffmpeg.html": b"<html>",
}


@pytest.mark.parametrize("kind", ["zip", "tar.xz", "tar.gz"])
def test_extract_members_takes_only_the_executables(tmp_path: Path, kind: str) -> None:
    archive = tmp_path / f"a.{kind}"
    if kind == "zip":
        make_zip(archive, FF_FILES, dirs=("top", "top/bin"))
    else:
        make_tar_xz(
            archive,
            FF_FILES,
            dirs=("top", "top/bin"),
            symlinks={"top/bin/ff": "ffmpeg"},
            mode="w:xz" if kind == "tar.xz" else "w:gz",
        )
    staging = tmp_path / "staging"
    staging.mkdir()
    files = extract_members(
        archive,
        kind,  # type: ignore[arg-type]
        FF,
        staging,
        max_bytes=10_000,
        optional={"LICENSE.txt": "top/LICENSE.txt"},
    )
    assert sorted(p.name for p in staging.iterdir()) == ["LICENSE.txt", "ffmpeg", "ffprobe"]
    assert (staging / "ffmpeg").read_bytes() == b"ffmpeg-bytes"
    assert files["ffprobe"]["size"] == len(b"ffprobe-bytes")
    assert len(files["ffmpeg"]["sha256"]) == 64


def test_extract_members_finds_a_moved_member_by_name(tmp_path: Path) -> None:
    # An override URL for another build: the top directory differs from the catalogue's.
    archive = make_zip(
        tmp_path / "a.zip",
        {"other-build/bin/ffmpeg": b"1", "other-build/bin/ffprobe": b"2"},
    )
    staging = tmp_path / "s"
    staging.mkdir()
    extract_members(archive, "zip", FF, staging, max_bytes=100)
    assert (staging / "ffmpeg").read_bytes() == b"1"


def test_extract_members_refuses_ambiguous_and_missing_members(tmp_path: Path) -> None:
    archive = make_zip(
        tmp_path / "a.zip",
        {"x/ffmpeg": b"1", "y/ffmpeg": b"2", "x/ffprobe": b"3"},
    )
    staging = tmp_path / "s"
    staging.mkdir()
    with pytest.raises(UnsafeArchive, match="several ffmpeg"):
        extract_members(archive, "zip", FF, staging, max_bytes=100)
    archive = make_zip(tmp_path / "b.zip", {"top/bin/ffmpeg": b"1"})
    staging = tmp_path / "s2"
    staging.mkdir()
    with pytest.raises(UnsafeArchive, match="no ffprobe"):
        extract_members(archive, "zip", FF, staging, max_bytes=100)


@pytest.mark.parametrize(
    ("files", "symlinks"),
    [
        ({"../evil.exe": b"x"}, None),  # zip slip
        ({"top/../../evil.exe": b"x"}, None),
        ({"/etc/cron.d/evil": b"x"}, None),
        ({"C:/Windows/evil.exe": b"x"}, None),
        ({"top/file.txt:stream": b"x"}, None),
        ({}, {"top/bin/link": "../../../etc/passwd"}),  # a symlink escaping the archive
        ({}, {"top/bin/link": "/etc/passwd"}),
    ],
)
def test_zip_traversal_and_escaping_symlinks_are_rejected(
    tmp_path: Path, files: dict[str, bytes], symlinks: dict[str, str] | None
) -> None:
    archive = make_zip(tmp_path / "evil.zip", {**FF_FILES, **files}, symlinks=symlinks)
    staging = tmp_path / "s"
    staging.mkdir()
    with pytest.raises(UnsafeArchive):
        extract_members(archive, "zip", FF, staging, max_bytes=10_000)
    assert not (tmp_path / "evil.exe").exists()
    assert not (tmp_path.parent / "evil.exe").exists()


@pytest.mark.parametrize(
    "extra",
    [
        {"files": {"../evil": b"x"}},
        {"files": {"/tmp/evil": b"x"}},
        {"symlinks": {"top/bin/ffmpeg2": "../../../../etc/passwd"}},
        {"symlinks": {"top/escape": "/etc"}},
        {"hardlinks": {"top/hard": "../outside"}},
        {"hardlinks": {"top/hard": "/etc/shadow"}},
        {"devices": ("top/dev-null",)},
    ],
)
def test_tar_traversal_links_and_devices_are_rejected(
    tmp_path: Path, extra: dict[str, object]
) -> None:
    files = {**FF_FILES, **extra.get("files", {})}  # type: ignore[dict-item]
    archive = make_tar_xz(
        tmp_path / "evil.tar.xz",
        files,
        symlinks=extra.get("symlinks"),  # type: ignore[arg-type]
        hardlinks=extra.get("hardlinks"),  # type: ignore[arg-type]
        devices=extra.get("devices", ()),  # type: ignore[arg-type]
    )
    staging = tmp_path / "s"
    staging.mkdir()
    with pytest.raises(UnsafeArchive):
        extract_members(archive, "tar.xz", FF, staging, max_bytes=10_000)
    assert not (tmp_path / "evil").exists()


def test_a_wanted_member_that_is_a_link_is_not_taken(tmp_path: Path) -> None:
    # The executable itself must be a regular file; an inner symlink is never followed.
    archive = make_tar_xz(
        tmp_path / "a.tar.xz",
        {"top/bin/ffprobe": b"p", "top/bin/real": b"r"},
        symlinks={"top/bin/ffmpeg": "real"},
    )
    staging = tmp_path / "s"
    staging.mkdir()
    with pytest.raises(UnsafeArchive, match="no ffmpeg"):
        extract_members(archive, "tar.xz", FF, staging, max_bytes=100)


def test_extract_size_cap(tmp_path: Path) -> None:
    archive = make_tar_xz(
        tmp_path / "a.tar.xz", {"top/bin/ffmpeg": b"x" * 5000, "top/bin/ffprobe": b"y"}
    )
    staging = tmp_path / "s"
    staging.mkdir()
    with pytest.raises(ToolTooLarge):
        extract_members(archive, "tar.xz", FF, staging, max_bytes=4000)


# --------------------------------------------------------------------------------------
# PATH helpers
# --------------------------------------------------------------------------------------


def _exe(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"#!/bin/sh\n")
    path.chmod(0o755)
    return path


def test_find_on_path_skips_excluded_and_relative_dirs(tmp_path: Path) -> None:
    host = detect_platform()
    name = host.exe("tool")
    mine = _exe(tmp_path / "base" / "tool" / "v1" / name)
    theirs = _exe(tmp_path / "usr" / "bin" / name)
    path_env = os.pathsep.join(["relative/dir", str(mine.parent), str(theirs.parent)])
    assert find_on_path(name, host, path_env=path_env) == mine
    assert find_on_path(name, host, exclude=[tmp_path / "base"], path_env=path_env) == theirs
    assert find_on_path("nothing", host, path_env=path_env) is None


@pytest.mark.skipif(os.name == "nt", reason="POSIX execute permission")
def test_find_on_path_needs_the_execute_bit_on_posix(tmp_path: Path) -> None:
    path = tmp_path / "tool"
    path.write_bytes(b"x")
    path.chmod(0o644)
    assert find_on_path("tool", LINUX, path_env=str(tmp_path)) is None
    path.chmod(0o755)
    assert find_on_path("tool", LINUX, path_env=str(tmp_path)) == path


def test_prepend_to_path() -> None:
    sep = os.pathsep
    env = {"PATH": sep.join(["/usr/bin", "/a", "/bin"])}
    value = prepend_to_path([Path("/a"), Path("/b")], env)
    assert value.split(sep) == [os.fspath(Path("/a")), os.fspath(Path("/b")), "/usr/bin", "/bin"]
    assert prepend_to_path([Path("/a"), Path("/b")], env) == value  # idempotent
    assert prepend_to_path([Path("/c")], {}) == os.fspath(Path("/c"))
