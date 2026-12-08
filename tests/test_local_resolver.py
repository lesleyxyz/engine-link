"""LocalResolver: serving Local tracks, matching other providers' tracks to owned files,
and refusing to reopen a file whose size changed since GetTrack."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from hub.config import ResolveConfig
from hub.core.models import Track
from hub.providers.base import TrackIndexView
from hub.providers.local import LocalConfig, LocalProvider
from hub.resolve.base import SUFFIX_TO_EXT, FileAudioSource, Resolver
from hub.resolve.local import LocalResolver
from tests.fakes import MemoryTrackIndex, make_provider_context, make_resolver_context
from tests.test_local_tags import copy_tone, tag_file


def local_track(path: Path, key: str, **fields: Any) -> Track:
    """A Local track as the scanner would index it (extras from a real stat)."""
    st = path.stat()
    extras = {
        "path": str(path),
        "size": st.st_size,
        "mtime_ns": st.st_mtime_ns,
        "ext": SUFFIX_TO_EXT[path.suffix.lower()],
        "root": key.split("/", 1)[0],
        "track_no": None,
    }
    extras.update(fields.pop("extras", {}))
    fields.setdefault("title", path.stem)
    fields.setdefault("playable", True)
    return Track(provider="local", key=key, extras=extras, **fields)


def file_size(path: str) -> int:
    return os.stat(path).st_size


def remote(**fields: Any) -> Track:
    fields.setdefault("title", "Alpha")
    fields.setdefault("artists", ["Zed"])
    return Track(provider="youtube", key=fields.pop("key", "vid123"), **fields)


async def start_resolver(
    tmp_path: Path, index: TrackIndexView | None, *, match: bool = True, runner: Any = None
) -> LocalResolver:
    resolver = LocalResolver()
    ctx = make_resolver_context(
        "local",
        ResolveConfig(match_owned_files=match),
        tmp_path / "resolver",
        indexes={"local": index} if index is not None else {},
    )
    if runner is not None:
        ctx.run_sync = runner
    await resolver.start(ctx)
    return resolver


async def read_all(source: FileAudioSource) -> bytes:
    return b"".join([chunk async for chunk in source.open_range(0, source.size - 1)])


@pytest.fixture
def files(tmp_path: Path) -> dict[str, Path]:
    music = tmp_path / "Music"
    return {
        "mp3": copy_tone("mp3", music / "alpha.mp3"),
        "flac": copy_tone("flac", music / "alpha.flac"),
        "ogg": copy_tone("ogg", music / "other.ogg"),
    }


def test_is_a_resolver() -> None:
    assert isinstance(LocalResolver(), Resolver)
    assert LocalResolver.id == "local"


# --------------------------------------------------------------------------------------
# Local tracks
# --------------------------------------------------------------------------------------


async def test_local_track_resolves_with_exact_size(tmp_path: Path, files: dict[str, Path]) -> None:
    track = local_track(files["mp3"], "Music/alpha.mp3")
    index = MemoryTrackIndex()
    await index.upsert([track])
    resolver = await start_resolver(tmp_path, index)
    source = await resolver.resolve(track)
    assert isinstance(source, FileAudioSource)
    st = files["mp3"].stat()
    assert (source.size, source.ext, source.mime) == (st.st_size, "mp3", "audio/mpeg")
    assert source.locator == {
        "track_key": "Music/alpha.mp3",
        "path": str(files["mp3"]),
        "size": st.st_size,
        "mtime_ns": st.st_mtime_ns,
    }
    assert await read_all(source) == files["mp3"].read_bytes()
    head = b"".join([c async for c in source.open_range(0, 1023)])
    assert head == files["mp3"].read_bytes()[:1024]


async def test_size_comes_from_a_fresh_stat(tmp_path: Path, files: dict[str, Path]) -> None:
    track = local_track(files["ogg"], "Music/other.ogg")
    index = MemoryTrackIndex()
    await index.upsert([track])
    with files["ogg"].open("ab") as fh:
        fh.write(b"\0" * 100)  # grew since the scan; the index still has the old size
    resolver = await start_resolver(tmp_path, index)
    source = await resolver.resolve(track)
    assert source is not None and source.size == files["ogg"].stat().st_size


async def test_local_track_not_resolvable(tmp_path: Path, files: dict[str, Path]) -> None:
    index = MemoryTrackIndex()
    resolver = await start_resolver(tmp_path, index)
    listed = local_track(files["mp3"], "Music/alpha.mp3")
    assert await resolver.resolve(listed) is None  # no longer in the library

    unplayable = local_track(files["flac"], "Music/alpha.flac", playable=False)
    await index.upsert([unplayable])
    assert await resolver.resolve(unplayable) is None

    gone = local_track(files["ogg"], "Music/other.ogg")
    await index.upsert([gone])
    files["ogg"].unlink()
    assert await resolver.resolve(gone) is None

    empty_path = tmp_path / "Music" / "empty.mp3"
    empty_path.write_bytes(b"")
    empty = local_track(empty_path, "Music/empty.mp3")
    await index.upsert([empty])
    assert await resolver.resolve(empty) is None

    no_path = local_track(files["mp3"], "Music/nopath.mp3", extras={"path": None})
    await index.upsert([no_path])
    assert await resolver.resolve(no_path) is None


async def test_index_record_wins_over_stale_catalog_copy(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    moved = tmp_path / "USB" / "alpha.mp3"
    moved.parent.mkdir()
    files["mp3"].rename(moved)
    stale = local_track(moved, "Music/alpha.mp3", extras={"path": str(files["mp3"])})
    current = local_track(moved, "Music/alpha.mp3")
    index = MemoryTrackIndex()
    await index.upsert([current])
    resolver = await start_resolver(tmp_path, index)
    source = await resolver.resolve(stale)
    assert source is not None and source.locator["path"] == str(moved)


async def test_without_local_index_uses_the_track_extras(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    resolver = await start_resolver(tmp_path, None)
    source = await resolver.resolve(local_track(files["flac"], "Music/alpha.flac"))
    assert source is not None and (source.ext, source.mime) == ("flac", "audio/flac")


async def test_stat_timeout_is_a_miss(tmp_path: Path, files: dict[str, Path]) -> None:
    async def hung(*args: Any, timeout: float | None = None, **kwargs: Any) -> Any:
        raise TimeoutError

    track = local_track(files["mp3"], "Music/alpha.mp3")
    resolver = await start_resolver(tmp_path, None, runner=hung)
    assert await resolver.resolve(track) is None


# --------------------------------------------------------------------------------------
# Matching other providers' tracks to owned files
# --------------------------------------------------------------------------------------


async def test_isrc_match(tmp_path: Path, files: dict[str, Path]) -> None:
    index = MemoryTrackIndex()
    owned = local_track(files["mp3"], "Music/alpha.mp3", title="Whatever", isrc="USRC17607839")
    await index.upsert([owned])
    resolver = await start_resolver(tmp_path, index)
    source = await resolver.resolve(remote(title="Different", isrc="USRC17607839"))
    assert source is not None and source.locator["track_key"] == "Music/alpha.mp3"


class ExactIsrcIndex(MemoryTrackIndex):
    """An index that compares ISRCs verbatim, as a plain SQL equality would."""

    def __init__(self) -> None:
        super().__init__()
        self.isrc_queries: list[str] = []

    async def find_by_isrc(self, isrc: str) -> list[Track]:
        self.isrc_queries.append(isrc)
        return [t for t in self.tracks.values() if t.isrc == isrc]


async def test_remote_isrc_is_normalized_before_lookup(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = ExactIsrcIndex()
    await index.upsert([local_track(files["mp3"], "Music/alpha.mp3", isrc="USRC17607839")])
    resolver = await start_resolver(tmp_path, index)
    source = await resolver.resolve(remote(title="Different", isrc=" us-rc1-76-07839 "))
    assert source is not None and index.isrc_queries == ["USRC17607839"]


async def test_isrc_duplicates_prefer_closest_duration_then_lossless(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    mp3 = local_track(files["mp3"], "Music/alpha.mp3", isrc="USRC17607839", duration_ms=2000)
    flac = local_track(files["flac"], "Music/alpha.flac", isrc="USRC17607839", duration_ms=2000)
    await index.upsert([mp3, flac])
    resolver = await start_resolver(tmp_path, index)
    hit = await resolver.resolve(remote(isrc="USRC17607839", duration_ms=2000))
    assert hit is not None and hit.ext == "flac"

    await index.upsert([mp3.model_copy(update={"duration_ms": 2100})])
    await index.upsert([flac.model_copy(update={"duration_ms": 9000})])
    hit = await resolver.resolve(remote(isrc="USRC17607839", duration_ms=2050))
    assert hit is not None and hit.ext == "mp3"


async def test_artist_title_within_duration_tolerance(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    owned = local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed"], duration_ms=200_000)
    await index.upsert([owned])
    resolver = await start_resolver(tmp_path, index)

    assert await resolver.resolve(remote(duration_ms=201_999)) is not None
    assert await resolver.resolve(remote(artists=["ZED"], title="alpha!", duration_ms=198_000))
    assert await resolver.resolve(remote(duration_ms=202_500)) is None  # 2.5 s off
    assert await resolver.resolve(remote(title="Beta", duration_ms=200_000)) is None


async def test_ambiguous_candidates_without_duration_are_rejected(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    radio = local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed"], duration_ms=180_000)
    extended = local_track(files["flac"], "Music/alpha.flac", artists=["Zed"], duration_ms=400_000)
    await index.upsert([radio, extended])
    resolver = await start_resolver(tmp_path, index)
    assert await resolver.resolve(remote(duration_ms=None)) is None

    # With a duration the two are no longer ambiguous.
    hit = await resolver.resolve(remote(duration_ms=400_500))
    assert hit is not None and hit.locator["track_key"] == "Music/alpha.flac"

    await index.delete(["Music/alpha.flac"])
    hit = await resolver.resolve(remote(duration_ms=None))
    assert hit is not None and hit.locator["track_key"] == "Music/alpha.mp3"


async def test_single_candidate_with_unknown_local_duration(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    owned = local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed"], mix="Radio Edit")
    await index.upsert([owned])
    resolver = await start_resolver(tmp_path, index)
    assert await resolver.resolve(remote(duration_ms=200_000)) is not None
    assert await resolver.resolve(remote(mix="Radio Edit", duration_ms=200_000)) is not None
    # Both mixes known and different: a different version, not the owned file.
    assert await resolver.resolve(remote(mix="Extended Mix", duration_ms=200_000)) is None

    await index.upsert([owned.model_copy(update={"mix": None})])
    assert await resolver.resolve(remote(mix="Original Mix")) is not None


async def test_single_candidate_out_of_tolerance_is_rejected(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    await index.upsert(
        [local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed"], duration_ms=100_000)]
    )
    resolver = await start_resolver(tmp_path, index)
    assert await resolver.resolve(remote(duration_ms=300_000)) is None


async def test_other_artists_are_tried_when_the_first_misses(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    await index.upsert([local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed", "Guest"])])
    resolver = await start_resolver(tmp_path, index)
    assert await resolver.resolve(remote(artists=["Guest", "Zed"])) is not None
    assert await resolver.resolve(remote(artists=[])) is None


async def test_unplayable_owned_files_are_not_matched(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    await index.upsert(
        [
            local_track(
                files["mp3"],
                "Music/alpha.mp3",
                artists=["Zed"],
                isrc="USRC17607839",
                playable=False,
            )
        ]
    )
    resolver = await start_resolver(tmp_path, index)
    assert await resolver.resolve(remote(isrc="USRC17607839")) is None
    assert await resolver.resolve(remote()) is None


async def test_matching_can_be_disabled_or_unavailable(
    tmp_path: Path, files: dict[str, Path]
) -> None:
    index = MemoryTrackIndex()
    await index.upsert([local_track(files["mp3"], "Music/alpha.mp3", artists=["Zed"])])
    off = await start_resolver(tmp_path, index, match=False)
    assert await off.resolve(remote()) is None
    assert await off.resolve(local_track(files["mp3"], "Music/alpha.mp3")) is not None
    no_index = await start_resolver(tmp_path, None)
    assert await no_index.resolve(remote()) is None


async def test_prepare_is_a_noop(tmp_path: Path, files: dict[str, Path]) -> None:
    resolver = await start_resolver(tmp_path, MemoryTrackIndex())
    assert await resolver.prepare(remote()) is None


# --------------------------------------------------------------------------------------
# reopen
# --------------------------------------------------------------------------------------


async def test_reopen_rebuilds_the_same_source(tmp_path: Path, files: dict[str, Path]) -> None:
    resolver = await start_resolver(tmp_path, None)
    source = await resolver.resolve(local_track(files["mp3"], "Music/alpha.mp3"))
    assert source is not None
    again = await resolver.reopen(dict(source.locator))
    assert again is not None
    assert (again.size, again.locator) == (source.size, source.locator)


async def test_reopen_refuses_changed_files(tmp_path: Path, files: dict[str, Path]) -> None:
    resolver = await start_resolver(tmp_path, None)
    grow = await resolver.resolve(local_track(files["mp3"], "Music/alpha.mp3"))
    touch = await resolver.resolve(local_track(files["flac"], "Music/alpha.flac"))
    assert grow is not None and touch is not None

    with files["mp3"].open("ab") as fh:
        fh.write(b"more bytes")
    assert await resolver.reopen(dict(grow.locator)) is None

    st = files["flac"].stat()
    os.utime(files["flac"], ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    assert await resolver.reopen(dict(touch.locator)) is None
    # Without a recorded mtime only the size is compared.
    assert await resolver.reopen({**touch.locator, "mtime_ns": None}) is not None


async def test_reopen_rejects_bad_locators(tmp_path: Path, files: dict[str, Path]) -> None:
    resolver = await start_resolver(tmp_path, None)
    size = files["ogg"].stat().st_size
    assert await resolver.reopen({"path": str(tmp_path / "nope.ogg"), "size": size}) is None
    assert await resolver.reopen({"path": str(files["ogg"])}) is None  # no promised size
    assert await resolver.reopen({"path": 42, "size": size}) is None
    assert await resolver.reopen({}) is None
    ok = await resolver.reopen({"path": str(files["ogg"]), "size": size, "evil": "x"})
    assert ok is not None and "evil" not in ok.locator


# --------------------------------------------------------------------------------------
# End to end with the provider's real index entries
# --------------------------------------------------------------------------------------


async def test_resolves_every_scanned_track(tmp_path: Path) -> None:
    root = tmp_path / "Lib"
    tag_file(copy_tone("mp3", root / "a.mp3"), title="A", artists=["X"], isrc="GBAYE0601498")
    for ext in ("m4a", "flac", "wav", "aiff", "ogg"):
        copy_tone(ext, root / "Sub" / f"t.{ext}")
    provider = LocalProvider()
    pctx = make_provider_context(
        "local", LocalConfig.model_validate({"paths": [str(root)]}), tmp_path / "data"
    )
    await provider.start(pctx)
    try:
        await provider.wait_scanned(timeout=30)
        resolver = await start_resolver(tmp_path, pctx.index)
        tracks = await pctx.index.collection("all")
        assert len(tracks) == 6
        for track in tracks:
            source = await resolver.resolve(track)
            assert source is not None, track.key
            assert source.size == file_size(track.extras["path"])
            assert source.ext == track.extras["ext"]
        by_isrc = await resolver.resolve(remote(title="Elsewhere", isrc="GBAYE0601498"))
        assert by_isrc is not None and by_isrc.locator["track_key"] == "Lib/a.mp3"
    finally:
        await provider.stop()
