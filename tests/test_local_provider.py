"""LocalProvider: scanning, incremental rescans, browse, search, lookup, artwork, health.

Every test builds a real music tree from the committed tones (tags written with mutagen)
and runs the provider against ``tests.fakes.MemoryTrackIndex``.
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

import hub.providers.local.scanner as scanner_mod
from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    PageRequest,
    SearchQuery,
    Track,
    TrackFilter,
)
from hub.providers.base import NotFound, Provider, ProviderContext
from hub.providers.local import LocalConfig, LocalProvider
from hub.providers.local.provider import nested_roots
from hub.providers.local.scanner import DirTree, RootSpec, make_root_specs, walk_root
from hub.resolve.base import MAX_FILE_SIZE
from tests.fakes import MemoryTrackIndex, make_provider_context
from tests.test_local_tags import copy_tone, jpeg_bytes, tag_file

ART = jpeg_bytes((250, 120, 0))
FOLDER_ART = jpeg_bytes((0, 120, 250), size=64)

KEYS = {
    "Music/a.mp3",
    "Music/b.flac",
    "Music/broken.mp3",
    "Music/House/01 - Cee - Gamma.wav",
    "Music/House/c.m4a",
    "Music/House/Deep/d.ogg",
    "Crate/e.aiff",
}


def build_library(base: Path) -> dict[str, Path]:
    """Two roots: ``Music`` (nested folders) and ``Other`` (configured as "Crate")."""
    music, other = base / "Music", base / "Other"
    tag_file(
        copy_tone("mp3", music / "a.mp3"),
        title="Alpha",
        artists=["Zed"],
        bpm="128",
        key="Am",
        isrc="USRC17607839",
        track="2",
        pictures=[(3, ART)],
    )
    tag_file(
        copy_tone("flac", music / "b.flac"), title="Beta (Extended Mix)", artists=["Abe"], track="1"
    )
    (music / "broken.mp3").write_bytes(os.urandom(4096))
    (music / "notes.txt").write_text("not audio", encoding="utf-8")
    copy_tone("mp3", music / ".hidden.mp3")
    copy_tone("wav", music / "House" / "01 - Cee - Gamma.wav")  # untagged: filename metadata
    tag_file(copy_tone("m4a", music / "House" / "c.m4a"), title="Delta", artists=["Bob"], track=5)
    (music / "House" / "cover.jpg").write_bytes(FOLDER_ART)
    tag_file(copy_tone("ogg", music / "House" / "Deep" / "d.ogg"), title="Echo", artists=["Dan"])
    (music / "Empty").mkdir()
    (music / "Empty" / "readme.txt").write_text("nothing here", encoding="utf-8")
    tag_file(copy_tone("aiff", other / "e.aiff"), title="Foxtrot", artists=["Eve"])
    return {
        "music": music,
        "other": other,
        "a": music / "a.mp3",
        "b": music / "b.flac",
        "wav": music / "House" / "01 - Cee - Gamma.wav",
        "c": music / "House" / "c.m4a",
        "d": music / "House" / "Deep" / "d.ogg",
        "e": other / "e.aiff",
    }


def library_config(lib: dict[str, Path], **overrides: Any) -> LocalConfig:
    data: dict[str, Any] = {
        "paths": [str(lib["music"]), {"path": str(lib["other"]), "name": "Crate"}],
        "rescan_interval_s": 3600,
    }
    data.update(overrides)
    return LocalConfig.model_validate(data)


Runner = Callable[..., Awaitable[tuple[LocalProvider, ProviderContext]]]


@pytest.fixture
async def run_provider(tmp_path: Path) -> AsyncIterator[Runner]:
    started: list[LocalProvider] = []

    async def run(
        config: LocalConfig, *, index: MemoryTrackIndex | None = None, wait: bool = True
    ) -> tuple[LocalProvider, ProviderContext]:
        provider = LocalProvider()
        ctx = make_provider_context(
            "local", config, tmp_path / "data", index=index or MemoryTrackIndex()
        )
        await provider.start(ctx)
        started.append(provider)
        if wait:
            await provider.wait_scanned(timeout=30)
        return provider, ctx

    yield run
    for provider in started:
        await provider.stop()


@pytest.fixture
def lib(tmp_path: Path) -> dict[str, Path]:
    return build_library(tmp_path / "lib")


@pytest.fixture
def tag_reads(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Names of files whose tags the scanner reads."""
    calls: list[str] = []
    real = scanner_mod.read_tags

    def counting(path: Path) -> Any:
        calls.append(Path(path).name)
        return real(path)

    monkeypatch.setattr(scanner_mod, "read_tags", counting)
    return calls


def index_of(ctx: ProviderContext) -> MemoryTrackIndex:
    assert isinstance(ctx.index, MemoryTrackIndex)
    return ctx.index


def bump_mtime(path: Path, seconds: int = 10) -> None:
    st = path.stat()
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + seconds * 1_000_000_000))


def make_dir_link(link: Path, target: Path) -> None:
    try:
        os.symlink(target, link, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        pass
    if sys.platform == "win32":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
        return
    pytest.skip("cannot create directory links on this system")


# --------------------------------------------------------------------------------------
# Config and identity
# --------------------------------------------------------------------------------------


def test_class_attributes() -> None:
    provider = LocalProvider()
    assert isinstance(provider, Provider)
    assert (LocalProvider.id, LocalProvider.title, LocalProvider.tag) == ("local", "Local", None)
    assert LocalProvider.capabilities == {
        Capability.SEARCH,
        Capability.BROWSE,
        Capability.LOOKUP,
        Capability.ARTWORK,
    }
    assert LocalProvider.config_model is LocalConfig


def test_config_accepts_strings_and_tables() -> None:
    cfg = LocalConfig.model_validate({"paths": ["/a", {"path": "/b", "name": " B "}]})
    assert [(str(p.path).replace("\\", "/"), p.name) for p in cfg.paths] == [
        ("/a", None),
        ("/b", "B"),
    ]
    assert cfg.rescan_interval_s == 300 and cfg.follow_symlinks is False
    assert cfg.max_file_size == MAX_FILE_SIZE and cfg.tag_timeout_s == 5.0
    assert cfg.artwork_filenames[0] == "cover.jpg"
    assert len(LocalConfig.model_validate({"paths": "/single"}).paths) == 1
    with pytest.raises(ValidationError):
        LocalConfig.model_validate({"paths": [], "pathz": []})
    with pytest.raises(ValidationError):
        LocalConfig.model_validate({"paths": [{"path": "/a", "nmae": "x"}]})
    with pytest.raises(ValidationError):
        LocalConfig.model_validate({"artwork_filenames": ["../cover.jpg"]})
    with pytest.raises(ValidationError):
        LocalConfig.model_validate({"tag_timeout_s": 0})


def test_root_names_are_unique(tmp_path: Path) -> None:
    specs = make_root_specs(
        [
            (tmp_path / "x" / "Music", None),
            (tmp_path / "y" / "music", None),
            (tmp_path / "z", "Music"),
            (tmp_path / "w", "a/b"),
            (tmp_path / "v", "Music-2"),
        ]
    )
    assert [s.name for s in specs] == ["Music", "music-2", "Music-3", "a-b", "Music-2-2"]
    assert all(os.path.isabs(s.path) for s in specs)


# --------------------------------------------------------------------------------------
# Scanning
# --------------------------------------------------------------------------------------


async def test_scan_indexes_supported_files(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, ctx = await run_provider(library_config(lib))
    index = index_of(ctx)
    assert set(index.tracks) == KEYS  # no notes.txt, no .hidden.mp3, no Empty folder

    a = index.tracks["Music/a.mp3"]
    st = lib["a"].stat()
    assert (a.provider, a.title, a.artists, a.bpm, a.key_camelot) == (
        "local",
        "Alpha",
        ["Zed"],
        128.0,
        "8A",
    )
    assert a.isrc == "USRC17607839"
    assert a.playable is True
    assert a.artwork == ArtworkRef(provider="local", key="Music/a.mp3")
    assert a.duration_ms is not None and a.duration_ms > 1000
    assert a.extras["path"] == str(lib["a"])
    assert (a.extras["size"], a.extras["mtime_ns"]) == (st.st_size, st.st_mtime_ns)
    assert (a.extras["ext"], a.extras["root"], a.extras["track_no"]) == ("mp3", "Music", 2)
    assert a.extras["embedded_art"] is True

    b = index.tracks["Music/b.flac"]
    assert (b.title, b.mix, b.artwork) == ("Beta", "Extended Mix", None)

    broken = index.tracks["Music/broken.mp3"]
    assert (broken.title, broken.artists, broken.extras["tag_error"]) == (
        "broken",
        [],
        "unreadable",
    )

    wav = index.tracks["Music/House/01 - Cee - Gamma.wav"]
    assert (wav.title, wav.artists, wav.extras["track_no"]) == ("Gamma", ["Cee"], 1)
    assert wav.artwork is not None and wav.extras["embedded_art"] is False  # folder cover

    e = index.tracks["Crate/e.aiff"]
    assert (e.title, e.extras["root"], e.extras["ext"]) == ("Foxtrot", "Crate", "aiff")

    health = await provider.health()
    assert health.status == HealthStatus.OK
    assert health.reason is not None and "7 tracks" in health.reason
    state = provider.scan_state()
    assert state["last_report"]["tracks"] == 7 and state["last_report"]["tag_errors"] == 1
    assert state["roots"]["Crate"]["status"] == "ok"


async def test_collections(lib: dict[str, Path], run_provider: Runner) -> None:
    _, ctx = await run_provider(library_config(lib))
    members = index_of(ctx).members
    assert members["all"] == [
        "Music/b.flac",  # Abe
        "Music/House/c.m4a",  # Bob
        "Music/House/01 - Cee - Gamma.wav",  # Cee
        "Music/House/Deep/d.ogg",  # Dan
        "Crate/e.aiff",  # Eve
        "Music/a.mp3",  # Zed
        "Music/broken.mp3",  # no artist: last
    ]
    assert members["dir:Music"] == ["Music/b.flac", "Music/a.mp3", "Music/broken.mp3"]
    assert members["dir:Music/House"] == ["Music/House/01 - Cee - Gamma.wav", "Music/House/c.m4a"]
    assert members["dir:Music/House/Deep"] == ["Music/House/Deep/d.ogg"]
    assert members["dir:Crate"] == ["Crate/e.aiff"]
    assert "dir:Music/Empty" not in members


async def test_dir_order_uses_disc_track_then_natural_filename(
    tmp_path: Path, run_provider: Runner
) -> None:
    album = tmp_path / "Album"
    tag_file(copy_tone("ogg", album / "x.ogg"), title="D2T1", track="1", disc="2")
    tag_file(copy_tone("ogg", album / "y.ogg"), title="D1T10", track="10", disc="1")
    tag_file(copy_tone("ogg", album / "z.ogg"), title="D1T2", track="2", disc="1")
    tag_file(copy_tone("ogg", album / "Track 10.ogg"), title="untracked 10")
    tag_file(copy_tone("ogg", album / "Track 9.ogg"), title="untracked 9")
    _, ctx = await run_provider(LocalConfig.model_validate({"paths": [str(album)]}))
    titles = [t.title for t in await ctx.index.collection("dir:Album")]
    assert titles == ["D1T2", "D1T10", "D2T1", "untracked 9", "untracked 10"]


async def test_start_returns_fast_while_scanning(
    lib: dict[str, Path], run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = threading.Event()
    real_walk = scanner_mod.walk_root

    def slow_walk(*args: Any, **kwargs: Any) -> Any:
        gate.wait(10)
        return real_walk(*args, **kwargs)

    monkeypatch.setattr(scanner_mod, "walk_root", slow_walk)
    started = time.monotonic()
    provider, _ = await run_provider(library_config(lib), wait=False)
    assert time.monotonic() - started < 2.0
    for _ in range(100):  # let the scan task reach the (blocked) walk
        if provider.scan_state()["scanning"]:
            break
        await asyncio.sleep(0.01)
    health = await provider.health()
    assert health.status == HealthStatus.OK and health.reason == "first scan in progress"
    roots = await provider.browse_roots()  # served (empty) while the first scan runs
    assert [n.key for n in roots] == ["all", "dir:Music", "dir:Crate"]
    gate.set()
    await provider.wait_scanned(timeout=30)
    assert (await provider.browse_roots())[0].track_count == 7


async def test_incremental_rescan(
    lib: dict[str, Path], run_provider: Runner, tag_reads: list[str]
) -> None:
    provider, ctx = await run_provider(library_config(lib))
    index = index_of(ctx)
    assert sorted(tag_reads) == sorted(Path(k).name for k in KEYS)

    # Nothing changed: no tag is read again.
    tag_reads.clear()
    report = await provider.rescan()
    assert report is not None and tag_reads == []
    assert (report.added, report.updated, report.removed) == (0, 0, 0)

    # Add, modify and delete.
    tag_file(copy_tone("mp3", lib["music"] / "House" / "new.mp3"), title="New", artists=["Ann"])
    tag_file(lib["a"], title="Alpha Two", artists=["Zed"])
    bump_mtime(lib["a"])
    lib["d"].unlink()
    report = await provider.rescan()
    assert report is not None
    assert sorted(tag_reads) == ["a.mp3", "new.mp3"]
    assert (report.added, report.updated, report.removed) == (1, 1, 1)
    assert index.tracks["Music/a.mp3"].title == "Alpha Two"
    assert index.tracks["Music/a.mp3"].extras["mtime_ns"] == lib["a"].stat().st_mtime_ns
    assert "Music/House/Deep/d.ogg" not in index.tracks
    assert index.members["all"][0] == "Music/b.flac"
    assert "Music/House/new.mp3" in index.members["all"]
    assert index.members["dir:Music/House"][-1] == "Music/House/new.mp3"
    assert "dir:Music/House/Deep" not in index.members  # its only track is gone

    page = await provider.browse("dir:Music/House", PageRequest())
    assert page.nodes == []  # Deep vanished from the tree
    with pytest.raises(NotFound):
        await provider.browse("dir:Music/House/Deep", PageRequest())


async def test_restart_compares_with_index_extras(
    lib: dict[str, Path], run_provider: Runner, tag_reads: list[str]
) -> None:
    index = MemoryTrackIndex()
    first, _ = await run_provider(library_config(lib), index=index)
    keys_before = dict(index.tracks)
    await first.stop()
    tag_reads.clear()

    second, _ = await run_provider(library_config(lib), index=index)
    assert tag_reads == []  # unchanged files are not re-read after a restart
    assert set(index.tracks) == set(keys_before)
    assert (await second.lookup("Music/a.mp3")) == keys_before["Music/a.mp3"]


async def test_browse_served_from_index_before_first_scan(
    lib: dict[str, Path], run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    index = MemoryTrackIndex()
    first, _ = await run_provider(library_config(lib), index=index)
    await first.stop()

    gate = threading.Event()
    real_walk = scanner_mod.walk_root
    monkeypatch.setattr(
        scanner_mod, "walk_root", lambda *a, **k: (gate.wait(10), real_walk(*a, **k))[1]
    )
    second, _ = await run_provider(library_config(lib), index=index, wait=False)
    roots = await second.browse_roots()
    assert [(n.key, n.track_count) for n in roots] == [
        ("all", 7),
        ("dir:Music", 3),
        ("dir:Crate", 1),
    ]
    page = await second.browse("dir:Music", PageRequest())
    assert [n.key for n in page.nodes] == ["dir:Music/House"]
    gate.set()
    await second.wait_scanned(timeout=30)


async def test_large_library_upserts_in_batches_without_blocking_the_loop(
    tmp_path: Path, run_provider: Runner
) -> None:
    root = tmp_path / "Big"
    source = Path(__file__).parent / "fixtures" / "audio" / "tone.ogg"
    data = source.read_bytes()
    for i in range(1050):
        folder = root / f"Folder {i // 100}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{i:04d} - Artist {i % 7} - Title {i}.ogg").write_bytes(data)

    index = MemoryTrackIndex()
    batches: list[int] = []
    real_upsert = index.upsert

    async def recording_upsert(tracks: Any) -> None:
        batches.append(len(tracks))
        await real_upsert(tracks)

    index.upsert = recording_upsert  # type: ignore[method-assign]

    gaps: list[float] = []
    stop = asyncio.Event()

    async def heartbeat() -> None:
        last = time.monotonic()
        while not stop.is_set():
            await asyncio.sleep(0.005)
            now = time.monotonic()
            gaps.append(now - last)
            last = now

    beat = asyncio.create_task(heartbeat())
    provider, _ = await run_provider(
        LocalConfig.model_validate({"paths": [str(root)]}), index=index
    )
    stop.set()
    await beat
    assert len(index.tracks) == 1050
    assert max(batches) <= 500 and sum(batches) == 1050
    assert max(gaps) < 1.0, f"event loop stalled for {max(gaps):.2f} s"
    page = await provider.browse("all", PageRequest(offset=1000, limit=500))
    assert (len(page.tracks), page.total_tracks, page.next_offset) == (50, 1050, None)
    assert len(page.nodes) == 0
    roots = await provider.browse_roots()
    folders = (await provider.browse("dir:Big", PageRequest())).nodes
    assert roots[0].track_count == 1050
    assert [n.title for n in folders][:3] == ["Folder 0", "Folder 1", "Folder 2"]
    assert [n.title for n in folders][-1] == "Folder 10"  # natural order


async def test_tag_read_timeout_falls_back_and_retries(
    lib: dict[str, Path], run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = scanner_mod.read_tags
    slow = {"a.mp3"}
    reads: list[str] = []

    def maybe_slow(path: Path) -> Any:
        reads.append(Path(path).name)
        if Path(path).name in slow:
            time.sleep(1.0)
        return real(path)

    monkeypatch.setattr(scanner_mod, "read_tags", maybe_slow)
    provider, ctx = await run_provider(library_config(lib, tag_timeout_s=0.2))
    a = index_of(ctx).tracks["Music/a.mp3"]
    assert a.extras["tag_error"] == "timeout"
    assert (a.title, a.artists) == ("a", [])  # filename-derived
    assert (await provider.browse("dir:Music", PageRequest())).total_tracks == 3

    slow.clear()
    reads.clear()
    await provider.rescan()
    assert reads == ["a.mp3"]  # only the timed-out file is retried
    a = index_of(ctx).tracks["Music/a.mp3"]
    assert (a.title, "tag_error" in a.extras) == ("Alpha", False)


async def test_oversized_files_are_indexed_unplayable(
    tmp_path: Path, run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "Caps"
    small = copy_tone("ogg", root / "small.ogg")
    big = copy_tone("wav", root / "big.wav")
    cap = (small.stat().st_size + big.stat().st_size) // 2
    (root / "empty.mp3").write_bytes(b"")
    _, ctx = await run_provider(
        LocalConfig.model_validate({"paths": [str(root)], "max_file_size": cap})
    )
    tracks = index_of(ctx).tracks
    assert tracks["Caps/small.ogg"].playable is True
    assert "unplayable_reason" not in tracks["Caps/small.ogg"].extras
    assert tracks["Caps/big.wav"].playable is False
    assert "limit" in tracks["Caps/big.wav"].extras["unplayable_reason"]
    assert tracks["Caps/empty.mp3"].playable is False
    assert tracks["Caps/empty.mp3"].extras["unplayable_reason"] == "empty file"


async def test_hard_cap_applies_above_configured_size(
    tmp_path: Path, run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "Hard"
    big = copy_tone("wav", root / "big.wav")
    monkeypatch.setattr(scanner_mod, "MAX_FILE_SIZE", big.stat().st_size - 1)
    provider, ctx = await run_provider(
        LocalConfig.model_validate({"paths": [str(root)], "max_file_size": 10**9})
    )
    assert index_of(ctx).tracks["Hard/big.wav"].playable is False

    # Raising the cap later flips playability without re-reading tags.
    monkeypatch.setattr(scanner_mod, "MAX_FILE_SIZE", MAX_FILE_SIZE)
    _, ctx2 = await run_provider(
        LocalConfig.model_validate({"paths": [str(root)], "max_file_size": 10**9}),
        index=index_of(ctx),
    )
    await provider.stop()
    track = index_of(ctx2).tracks["Hard/big.wav"]
    assert track.playable is True and "unplayable_reason" not in track.extras


async def test_unicode_names_use_nfc_keys(tmp_path: Path, run_provider: Runner) -> None:
    root = tmp_path / "Uni"
    nfd = root / "Café.mp3"
    copy_tone("mp3", nfd)
    try:
        copy_tone("mp3", root / "bad\udc80.mp3")
    except (OSError, UnicodeError):
        pass  # the filesystem refuses undecodable names: nothing to skip then
    _, ctx = await run_provider(LocalConfig.model_validate({"paths": [str(root)]}))
    tracks = index_of(ctx).tracks
    assert set(tracks) == {"Uni/Café.mp3"}  # undecodable names are skipped
    assert tracks["Uni/Café.mp3"].extras["path"] == str(nfd)  # the real name


async def test_symlinks_skipped_unless_followed_and_loops_guarded(
    tmp_path: Path, run_provider: Runner
) -> None:
    root = tmp_path / "Linked"
    outside = tmp_path / "Outside"
    copy_tone("ogg", root / "Sub" / "real.ogg")
    copy_tone("ogg", outside / "elsewhere.ogg")
    make_dir_link(root / "Sub" / "loop", root)  # points back at the root
    make_dir_link(root / "Ext", outside)

    _, ctx = await run_provider(LocalConfig.model_validate({"paths": [str(root)]}))
    assert set(index_of(ctx).tracks) == {"Linked/Sub/real.ogg"}

    _, ctx2 = await run_provider(
        LocalConfig.model_validate({"paths": [str(root)], "follow_symlinks": True})
    )
    assert set(index_of(ctx2).tracks) == {"Linked/Sub/real.ogg", "Linked/Ext/elsewhere.ogg"}


def test_loop_guard_works_without_inode_numbers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Some network / FUSE filesystems report st_ino == 0 for everything: subfolders must
    # still be walked, and a link back to the root must still be caught.
    root = tmp_path / "NoIno"
    copy_tone("ogg", root / "A" / "B" / "deep.ogg")
    copy_tone("ogg", root / "top.ogg")
    make_dir_link(root / "A" / "loop", root)
    real_stat = os.stat

    def stat_without_inodes(path: Any, *args: Any, **kwargs: Any) -> Any:
        st = real_stat(path, *args, **kwargs)
        if not os.fspath(path).startswith(str(root)):
            return st
        return SimpleNamespace(st_mode=st.st_mode, st_dev=st.st_dev, st_ino=0)

    monkeypatch.setattr(scanner_mod.os, "stat", stat_without_inodes)
    result = walk_root(
        RootSpec(name="NoIno", path=str(root)), follow_symlinks=True, artwork_filenames=[]
    )
    monkeypatch.undo()
    assert result.status == "ok"
    assert sorted(f.key for f in result.files) == ["NoIno/A/B/deep.ogg", "NoIno/top.ogg"]


def test_nested_roots_are_detected(tmp_path: Path) -> None:
    specs = make_root_specs(
        [(tmp_path / "Music", None), (tmp_path / "Music" / "House", None), (tmp_path / "Mus", None)]
    )
    assert [(o.name, i.name) for o, i in nested_roots(specs)] == [("Music", "House")]


# --------------------------------------------------------------------------------------
# Roots that are missing or go away
# --------------------------------------------------------------------------------------


async def test_missing_root_is_degraded_not_fatal(
    lib: dict[str, Path], tmp_path: Path, run_provider: Runner
) -> None:
    missing = tmp_path / "NotThereYet"
    config = LocalConfig.model_validate({"paths": [str(missing), str(lib["music"])]})
    provider, ctx = await run_provider(config)
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and "NotThereYet" in health.reason
    assert len(index_of(ctx).tracks) == 6  # the other root is fully scanned
    assert [n.key for n in await provider.browse_roots()] == [
        "all",
        "dir:NotThereYet",
        "dir:Music",
    ]
    empty = await provider.browse("dir:NotThereYet", PageRequest())
    assert (empty.tracks, empty.total_tracks) == ([], 0)

    copy_tone("ogg", missing / "late.ogg")
    await provider.rescan()
    assert (await provider.health()).status == HealthStatus.OK
    assert "NotThereYet/late.ogg" in index_of(ctx).tracks


async def test_root_going_away_keeps_its_tracks(
    lib: dict[str, Path], run_provider: Runner, tag_reads: list[str]
) -> None:
    provider, ctx = await run_provider(library_config(lib))
    away = lib["other"].with_name("Other-unplugged")
    lib["other"].rename(away)
    report = await provider.rescan()
    assert report is not None and report.kept == 1 and report.removed == 0
    assert "Crate/e.aiff" in index_of(ctx).tracks
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED and "Crate" in (health.reason or "")

    away.rename(lib["other"])
    tag_reads.clear()
    await provider.rescan()
    assert tag_reads == []
    assert (await provider.health()).status == HealthStatus.OK


async def test_unlistable_folder_keeps_its_tracks(
    lib: dict[str, Path], run_provider: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider, ctx = await run_provider(library_config(lib))
    real_scandir = os.scandir

    def flaky(path: Any) -> Any:
        if os.fspath(path).endswith("House"):
            raise PermissionError(13, "Permission denied", os.fspath(path))
        return real_scandir(path)

    monkeypatch.setattr(scanner_mod.os, "scandir", flaky)
    report = await provider.rescan()
    monkeypatch.undo()
    assert report is not None
    assert (report.kept, report.removed, report.failed_dirs) == (3, 0, 1)
    assert set(index_of(ctx).tracks) == KEYS
    assert (await provider.health()).status == HealthStatus.OK  # a subfolder is not a root


async def test_no_paths_configured(run_provider: Runner) -> None:
    provider, _ = await run_provider(LocalConfig())
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED and "no paths" in (health.reason or "")
    roots = await provider.browse_roots()
    assert [(n.key, n.track_count) for n in roots] == [("all", 0)]


async def test_health_never_raises_before_start() -> None:
    health = await LocalProvider().health()
    assert health.status == HealthStatus.DOWN


async def test_stop_cancels_the_scan_loop(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, _ = await run_provider(library_config(lib))
    task = provider._scan_task
    assert task is not None and not task.done()
    await provider.stop()
    assert task.done()
    await provider.stop()  # idempotent


async def test_request_rescan_wakes_the_loop(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, ctx = await run_provider(library_config(lib))
    copy_tone("ogg", lib["music"] / "woken.ogg")
    provider.request_rescan()
    for _ in range(200):
        if "Music/woken.ogg" in index_of(ctx).tracks:
            break
        await asyncio.sleep(0.05)
    assert "Music/woken.ogg" in index_of(ctx).tracks


# --------------------------------------------------------------------------------------
# Browse, search, lookup, artwork
# --------------------------------------------------------------------------------------


async def test_browse_roots(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, _ = await run_provider(library_config(lib))
    roots = await provider.browse_roots()
    assert [(n.key, n.title, n.kind, n.has_children, n.track_count) for n in roots] == [
        ("all", "All tracks", "playlist", False, 7),
        ("dir:Music", "Music", "folder", True, 3),
        ("dir:Crate", "Crate", "folder", True, 1),
    ]
    assert all(n.provider == "local" for n in roots)


async def test_browse_nested_dirs_with_paging(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, _ = await run_provider(library_config(lib))

    music = await provider.browse("dir:Music", PageRequest(offset=0, limit=2))
    assert [(n.key, n.title, n.has_children, n.track_count) for n in music.nodes] == [
        ("dir:Music/House", "House", True, 2)
    ]
    assert [t.key for t in music.tracks] == ["Music/b.flac", "Music/a.mp3"]
    assert (music.total_tracks, music.next_offset, music.cache_ttl_s) == (3, 2, 60)

    rest = await provider.browse("dir:Music", PageRequest(offset=2, limit=2))
    assert [t.key for t in rest.tracks] == ["Music/broken.mp3"]
    assert rest.next_offset is None

    house = await provider.browse("dir:Music/House", PageRequest())
    assert [(n.key, n.has_children, n.track_count) for n in house.nodes] == [
        ("dir:Music/House/Deep", False, 1)
    ]
    assert [t.title for t in house.tracks] == ["Gamma", "Delta"]

    everything = await provider.browse("all", PageRequest(offset=5, limit=10))
    assert [t.key for t in everything.tracks] == ["Music/a.mp3", "Music/broken.mp3"]
    assert (everything.nodes, everything.total_tracks, everything.next_offset) == ([], 7, None)

    first = await provider.browse("all", PageRequest(offset=0, limit=3))
    assert first.next_offset == 3

    for bad in ("dir:Nope", "dir:Music/Empty", "dir:Music/House/Nope", "bogus", "dir:", ""):
        with pytest.raises(NotFound):
            await provider.browse(bad, PageRequest())


async def test_search(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, _ = await run_provider(library_config(lib))
    page = await provider.search(SearchQuery(text="alpha", normalized="alpha"))
    assert [t.key for t in page.tracks] == ["Music/a.mp3"]
    assert page.cache_ttl_s == 60

    by_mix = await provider.search(SearchQuery(text="extended", normalized="extended"))
    assert [t.key for t in by_mix.tracks] == ["Music/b.flac"]

    keyed = await provider.search(
        SearchQuery(text="zed", normalized="zed", filters=[TrackFilter(field="key", values=["Am"])])
    )
    assert [t.key for t in keyed.tracks] == ["Music/a.mp3"]
    wrong_key = await provider.search(
        SearchQuery(text="zed", normalized="zed", filters=[TrackFilter(field="key", values=["9A"])])
    )
    assert wrong_key.tracks == []
    filtered_only = await provider.search(
        SearchQuery(text="", normalized="", filters=[TrackFilter(field="bpm", values=["128"])])
    )
    assert [t.key for t in filtered_only.tracks] == ["Music/a.mp3"]
    assert (await provider.search(SearchQuery(text="  ", normalized=""))).tracks == []
    limited = await provider.search(SearchQuery(text="a", normalized="a", limit=2))
    assert len(limited.tracks) == 2


async def test_lookup(lib: dict[str, Path], run_provider: Runner) -> None:
    provider, _ = await run_provider(library_config(lib))
    track = await provider.lookup("Crate/e.aiff")
    assert isinstance(track, Track) and track.title == "Foxtrot"
    assert await provider.lookup("Crate/missing.aiff") is None


async def test_artwork_embedded_and_folder_cover(
    lib: dict[str, Path], run_provider: Runner
) -> None:
    provider, ctx = await run_provider(library_config(lib))
    tracks = index_of(ctx).tracks
    embedded = await provider.artwork(tracks["Music/a.mp3"].artwork)  # type: ignore[arg-type]
    assert embedded == ART
    folder = await provider.artwork(tracks["Music/House/c.m4a"].artwork)  # type: ignore[arg-type]
    assert folder == FOLDER_ART
    assert await provider.artwork(ArtworkRef(provider="local", key="Music/b.flac")) is None
    with pytest.raises(NotFound):
        await provider.artwork(ArtworkRef(provider="local", key="Music/nope.mp3"))


async def test_folder_cover_added_later_sets_artwork_without_reread(
    lib: dict[str, Path], run_provider: Runner, tag_reads: list[str]
) -> None:
    provider, ctx = await run_provider(library_config(lib))
    assert index_of(ctx).tracks["Crate/e.aiff"].artwork is None
    (lib["other"] / "Folder.JPG").write_bytes(FOLDER_ART)  # case-insensitive match
    tag_reads.clear()
    report = await provider.rescan()
    assert report is not None and report.touched == 1 and tag_reads == []
    track = index_of(ctx).tracks["Crate/e.aiff"]
    assert track.artwork == ArtworkRef(provider="local", key="Crate/e.aiff")
    assert await provider.artwork(track.artwork) == FOLDER_ART


async def test_moved_root_keeps_keys_and_updates_paths(
    lib: dict[str, Path], tmp_path: Path, run_provider: Runner, tag_reads: list[str]
) -> None:
    index = MemoryTrackIndex()
    first, _ = await run_provider(library_config(lib), index=index)
    await first.stop()
    moved = tmp_path / "elsewhere" / "Crate-on-usb"
    moved.parent.mkdir()
    lib["other"].rename(moved)
    tag_reads.clear()
    config = LocalConfig.model_validate(
        {"paths": [str(lib["music"]), {"path": str(moved), "name": "Crate"}]}
    )
    await run_provider(config, index=index)
    assert tag_reads == []  # same content: only the path is refreshed
    assert index.tracks["Crate/e.aiff"].extras["path"] == str(moved / "e.aiff")


def test_dir_tree_build() -> None:
    tree = DirTree.build(["R", "S"], {"R/a/b": 2, "R": 1, "R/a/c 10": 1, "R/a/c 9": 1, "X/y": 4}, 5)
    assert tree.children["R"] == ("R/a",)
    assert tree.children["R/a"] == ("R/a/b", "R/a/c 9", "R/a/c 10")
    assert tree.has("R/a") and tree.has("S") and not tree.has("X/y") and not tree.has("R/z")
    assert tree.own == {"R/a/b": 2, "R": 1, "R/a/c 10": 1, "R/a/c 9": 1}
