"""The "Hub tests" playlist (hub/core/testtracks.py, ``hub test-m4a``): it appears while a
test file is registered (or with ``[debug] test_tracks``), and its tracks load over the
bridge as the files themselves."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

from hub.core import testtracks
from hub.main import cli
from hub.resolve import mp4box
from tests.test_bridge import MEDIA_PATH_RE, bridge_config, bridged

FFMPEG = shutil.which("ffmpeg")


def titles(playlists: list[dict[str, Any]]) -> list[str]:
    return [p["title"] for p in playlists]


async def test_the_folder_shows_while_test_files_are_registered(tmp_path: Path) -> None:
    config = bridge_config()
    data_dir = tmp_path / "hubdata"
    config.server.data_dir = data_dir
    async with bridged(tmp_path, config=config) as world:
        await world.settle()
        assert "Hub tests" not in titles((await world.ok("GET", "/playlists"))["playlists"])

        testtracks.write_wav_test(data_dir, seconds=1.0, junk_bytes=20_000)
        if FFMPEG:
            testtracks.write_m4a_test(data_dir, ffmpeg=FFMPEG, seconds=1.0, free_bytes=20_000)
        await world.core._check_test_tracks()
        await world.settle()
        playlists = (await world.ok("GET", "/playlists"))["playlists"]
        assert titles(playlists)[-1] == "Hub tests"
        rows = await world.listed(playlists[-1]["id"])
        assert len(rows) == (2 if FFMPEG else 1)
        for row in rows:
            media = (await world.track(row["number"], "get_track"))["media"]
            match = MEDIA_PATH_RE.fullmatch(media["path"])
            assert match is not None
            name = testtracks.M4A_NAME if match.group(2) == "m4a" else testtracks.WAV_NAME
            body = (await world.media(match.group(1))).content
            assert body == (data_dir / testtracks.TESTS_DIR / name).read_bytes()
            if match.group(2) == "m4a":
                kinds = [b.kind for b in mp4box.iter_boxes(body)]
                assert kinds == [b"ftyp", b"free", b"moov", b"mdat", b"free"]

        testtracks.remove(data_dir)
        await world.core._check_test_tracks()
        await world.settle()
        assert "Hub tests" not in titles((await world.ok("GET", "/playlists"))["playlists"])


@pytest.mark.skipif(FFMPEG is None, reason="ffmpeg is not on PATH")
def test_the_command_writes_both_files(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = tmp_path / "config.toml"
    config.write_text(f'[server]\ndata_dir = "{(tmp_path / "d").as_posix()}"\n', "utf-8")
    assert cli(["test-m4a", "--config", str(config), "--seconds", "2"]) == 0
    folder = tmp_path / "d" / testtracks.TESTS_DIR
    assert (folder / testtracks.M4A_NAME).is_file() and (folder / testtracks.WAV_NAME).is_file()
    assert "Hub tests" in capsys.readouterr().out
    assert cli(["test-m4a", "--config", str(config), "--remove"]) == 0
    assert not folder.exists()
