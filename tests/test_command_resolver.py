"""The generic command resolver (hub/resolve/command.py): templates, safe argv building,
running and killing the external tool, and storing what it produced.

The "downloader" is a small Python script run with ``sys.executable``, driven by a JSON
spec, so every test runs the same way on Windows and POSIX.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import os
import sys
import tempfile
import textwrap
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from hub.config import ResolveConfig
from hub.core.models import Track
from hub.resolve import command as command_module
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import (
    AcquisitionFailed,
    AudioExt,
    CachedAudio,
    NotAcquirable,
)
from hub.resolve.command import (
    CommandResolver,
    CommandSettings,
    TemplateError,
    choose_file,
    parse_template,
    placeholder_values,
    render_argv,
)
from hub.storage.db import Database
from tests.fakes import FakeClock, make_resolver_context

AUDIO = Path(__file__).parent / "fixtures" / "audio"

TOOL = textwrap.dedent(
    """
    import json, os, shutil, subprocess, sys, time

    spec = json.load(open(sys.argv[1], encoding="utf-8"))
    args = sys.argv[2:]

    def note(path, text=""):
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text)

    if "journal" in spec:
        note(spec["journal"], "start\\n")
    if "dump" in spec:
        with open(spec["dump"], "w", encoding="utf-8") as fh:
            json.dump({
                "args": args,
                "cwd": os.getcwd(),
                "env": {k: os.environ.get(k) for k in spec.get("env_keys", [])},
            }, fh)
    for name, src in spec.get("files", {}).items():
        dest = os.path.join(os.getcwd(), name)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        if src is None:
            open(dest, "wb").close()
        else:
            shutil.copyfile(src, dest)
    if "spam" in spec:
        sys.stderr.write("x" * spec["spam"] + " END")
    if "stderr" in spec:
        sys.stderr.write(spec["stderr"])
    sys.stderr.flush()
    if "child" in spec:
        kwargs = {"stdout": sys.stdout, "stderr": sys.stderr} if spec.get("share_pipes") else {}
        subprocess.Popen([sys.executable, "-c", spec["child"]], **kwargs)
        deadline = time.time() + 10
        while not os.path.exists(spec["child_ready"]) and time.time() < deadline:
            time.sleep(0.02)
    if "started" in spec:
        note(spec["started"])
    time.sleep(spec.get("sleep", 0))
    if "survived" in spec:
        note(spec["survived"])
    if "journal" in spec:
        note(spec["journal"], "end\\n")
    sys.exit(spec.get("exit", 0))
    """
)


# --------------------------------------------------------------------------------------
# Helpers and fixtures
# --------------------------------------------------------------------------------------


class Tool:
    """Writes the fake downloader and its per-test JSON specs."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.script = root / "tool.py"
        self.script.write_text(TOOL, encoding="utf-8")
        self._count = 0

    def spec(self, **spec: Any) -> str:
        self._count += 1
        path = self.root / f"spec{self._count}.json"
        path.write_text(json.dumps(spec), encoding="utf-8")
        return str(path)

    def argv(self, *args: str, **spec: Any) -> list[str]:
        return [sys.executable, str(self.script), self.spec(**spec), *args]


@pytest.fixture
def tool(tmp_path: Path) -> Tool:
    root = tmp_path / "tool"
    root.mkdir()
    return Tool(root)


@pytest.fixture
async def cache(tmp_path: Path) -> AsyncIterator[AudioCache]:
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    c = AudioCache(db, tmp_path / "audio", FakeClock(), auto_gc=False)
    await c.start()
    try:
        yield c
    finally:
        await c.close()
        await db.close()


async def start_resolver(settings: CommandSettings, cache: Any, tmp_path: Path) -> CommandResolver:
    ctx = dataclasses.replace(
        make_resolver_context("command", ResolveConfig(), tmp_path / "data"),
        settings=settings,
        audio_cache=cache,
    )
    resolver = CommandResolver()
    await resolver.start(ctx)
    return resolver


def beatport_track(**overrides: Any) -> Track:
    fields: dict[str, Any] = {
        "provider": "beatport",
        "key": "17000001",
        "title": "My Title",
        "artists": ["Artist One", "Artist Two"],
        "mix": "Extended Mix",
        "album": "The Album",
        "label": "Some Label",
        "isrc": "GBAAA2600001",
        "web_url": "https://www.beatport.com/track/my-title/17000001",
    }
    fields.update(overrides)
    return Track(**fields)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def leftover_work_dirs(cache: AudioCache) -> list[Path]:
    return list((cache.root / ".work").iterdir())


async def wait_for_file(path: Path, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not await asyncio.to_thread(path.exists):
        if time.monotonic() > deadline:
            raise AssertionError(f"{path.name} never appeared")
        await asyncio.sleep(0.02)


# --------------------------------------------------------------------------------------
# Templates (no processes)
# --------------------------------------------------------------------------------------


def test_placeholders_are_filled_one_argument_each(tmp_path: Path) -> None:
    template = [
        "tool",
        "{provider}",
        "{key}",
        "{web_url}",
        "{isrc}",
        "{artist}",
        "{artists}",
        "{title}",
        "{mix}",
        "{album}",
        "{label}",
        "{query}",
        "{out_dir}",
        "--name={artist} - {title}.flac",
        "{{literal}}",
    ]
    values = placeholder_values(beatport_track(), tmp_path)
    argv = render_argv(parse_template(template), values)
    assert argv == [
        "tool",
        "beatport",
        "17000001",
        "https://www.beatport.com/track/my-title/17000001",
        "GBAAA2600001",
        "Artist One",
        "Artist One, Artist Two",
        "My Title",
        "Extended Mix",
        "The Album",
        "Some Label",
        "Artist One, Artist Two - My Title (Extended Mix)",
        os.fspath(tmp_path),
        "--name=Artist One - My Title.flac",
        "{literal}",
    ]


def test_query_without_artists_or_mix(tmp_path: Path) -> None:
    values = placeholder_values(beatport_track(artists=[], mix=None), tmp_path)
    assert values["query"] == "My Title"
    assert values["artist"] is None and values["artists"] is None


@pytest.mark.parametrize(
    "arg",
    ["{nope}", "{title.upper}", "{artists[0]}", "{title!r}", "{title:>20}", "{title", "x}", "{}"],
)
def test_strict_templates_reject_anything_but_known_names(arg: str) -> None:
    with pytest.raises(TemplateError):
        parse_template(["tool", arg])


def test_the_program_takes_no_placeholders() -> None:
    with pytest.raises(TemplateError, match="program"):
        parse_template(["{title}", "x"])
    with pytest.raises(TemplateError):
        parse_template([])


def test_values_that_would_become_options_are_refused(tmp_path: Path) -> None:
    from hub.resolve.command import MissingValue, UnsafeArgument

    values = placeholder_values(beatport_track(title="-rf --exec=evil"), tmp_path)
    with pytest.raises(UnsafeArgument):
        render_argv(parse_template(["tool", "{title}"]), values)
    # An option the template spells out, a value after a literal prefix, or anything
    # after "--" is fine.
    assert render_argv(parse_template(["tool", "--title={title}"]), values)[1] == (
        "--title=-rf --exec=evil"
    )
    assert render_argv(parse_template(["tool", "t:{title}"]), values)[1] == "t:-rf --exec=evil"
    assert render_argv(parse_template(["tool", "--", "{title}"]), values)[2] == "-rf --exec=evil"
    with pytest.raises(MissingValue):
        render_argv(parse_template(["tool", "{isrc}"]), {**values, "isrc": None})


def test_choose_file_prefers_the_title_then_the_mix_then_size(tmp_path: Path) -> None:
    t = beatport_track()
    files = [
        (tmp_path / "Other Song.mp3", 9_000_000),
        (tmp_path / "Artist One - My Title (Radio Edit).flac", 30_000_000),
        (tmp_path / "Artist One - My Title (Extended Mix).m4a", 8_000_000),
    ]
    assert choose_file(files, t).name == "Artist One - My Title (Extended Mix).m4a"
    unnamed = [(tmp_path / "a.mp3", 100), (tmp_path / "b.wav", 300), (tmp_path / "c.ogg", 200)]
    assert choose_file(unnamed, t).name == "b.wav"


def test_settings_validation() -> None:
    assert CommandSettings().commands == {}
    with pytest.raises(ValueError):
        CommandSettings.model_validate({"commands": {"beatport": []}})
    with pytest.raises(ValueError):
        CommandSettings.model_validate({"timeout_s": 0})
    with pytest.raises(ValueError):
        CommandSettings.model_validate({"max_parallel": 0})
    with pytest.raises(ValueError):
        CommandSettings.model_validate({"comands": {}})  # typo: extra keys are refused


# --------------------------------------------------------------------------------------
# Running the command
# --------------------------------------------------------------------------------------


async def test_prepare_stores_the_produced_file(
    cache: AudioCache, tool: Tool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dump = tmp_path / "dump.json"
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                "{web_url}",
                "--out",
                "{out_dir}",
                files={"Artist One - My Title.m4a": str(AUDIO / "tone.m4a")},
                dump=str(dump),
                env_keys=["HUB_TEST_TOKEN"],
            )
        },
        env={"HUB_TEST_TOKEN": "s3cret-value"},
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    t = beatport_track()
    assert resolver.handles(t)
    assert not resolver.handles(beatport_track(provider="youtube"))
    assert await resolver.resolve(t) is None  # the cache resolver serves the result

    with caplog.at_level(logging.DEBUG):
        await resolver.prepare(t)

    info = await cache.info(t.ref)
    assert info is not None and info.ext == "m4a"
    assert info.source == f"command:{Path(sys.executable).name}"
    assert info.path.read_bytes() == (AUDIO / "tone.m4a").read_bytes()
    seen = read_json(dump)
    assert seen["args"][0] == t.web_url and seen["args"][1] == "--out"
    assert Path(seen["cwd"]) == Path(seen["args"][2])  # runs inside its out dir
    assert Path(seen["cwd"]).parent == cache.root / ".work"
    assert seen["env"] == {"HUB_TEST_TOKEN": "s3cret-value"}
    assert leftover_work_dirs(cache) == []  # the temp dir is always removed
    assert "s3cret-value" not in caplog.text  # env values are never logged


async def test_metadata_cannot_escape_its_argument(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    dump = tmp_path / "dump.json"
    nasty = 'Say "hi"; rm -rf / && $(echo pwned) `whoami` | tee x > y %PATH% ^& \\" end\\'
    settings = CommandSettings(
        commands={
            "youtube": tool.argv(
                "{title}",
                "--query={query}",
                files={"song.mp3": str(AUDIO / "tone.mp3")},
                dump=str(dump),
            )
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    t = Track(provider="youtube", key="dQw4w9WgXcQ", title=nasty, artists=["A&B"])

    await resolver.prepare(t)

    assert read_json(dump)["args"] == [nasty, f"--query=A&B - {nasty}"]
    assert await cache.info(t.ref) is not None


async def test_several_files_pick_the_title_match(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                files={
                    "Other Song.mp3": str(AUDIO / "tone.mp3"),
                    "nested/dir/Artist One - My Title (Extended Mix).flac": str(
                        AUDIO / "tone.flac"
                    ),
                    "My Title (Radio Edit).wav": str(AUDIO / "tone.wav"),
                    "cover.jpg": str(AUDIO / "tone.mp3"),
                    "My Title (Extended Mix).aiff.part": str(AUDIO / "tone.aiff"),
                }
            )
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    t = beatport_track()

    await resolver.prepare(t)

    info = await cache.info(t.ref)
    assert info is not None and info.ext == "flac"
    assert leftover_work_dirs(cache) == []


async def test_without_a_title_match_the_largest_file_wins(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                files={"a.mp3": str(AUDIO / "tone.mp3"), "b.aiff": str(AUDIO / "tone.aiff")}
            )
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    t = beatport_track(title="Unrelated")
    await resolver.prepare(t)
    info = await cache.info(t.ref)
    assert info is not None and info.ext == "aiff"


async def test_a_failing_command_is_a_transient_failure(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={"beatport": tool.argv(stderr="error: track 17000001 is not available\n", exit=3)}
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    with pytest.raises(AcquisitionFailed) as caught:
        await resolver.prepare(beatport_track())

    message = str(caught.value)
    assert "exited with status 3" in message
    assert "error: track 17000001 is not available" in message
    assert await cache.info("beatport:17000001") is None
    assert leftover_work_dirs(cache) == []


async def test_env_values_never_reach_error_messages(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={"beatport": tool.argv(stderr="login failed for token s3cret-value\n", exit=2)},
        env={"HUB_TEST_TOKEN": "s3cret-value", "HUB_TEST_MODE": "for"},
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    with pytest.raises(AcquisitionFailed) as caught:
        await resolver.prepare(beatport_track())

    message = str(caught.value)
    assert "s3cret-value" not in message
    assert "login failed for token ***" in message  # a too short value is left alone


async def test_error_output_is_bounded(cache: AudioCache, tool: Tool, tmp_path: Path) -> None:
    settings = CommandSettings(commands={"beatport": tool.argv(spam=2_000_000, exit=1)})
    resolver = await start_resolver(settings, cache, tmp_path)
    with pytest.raises(AcquisitionFailed) as caught:
        await resolver.prepare(beatport_track())
    message = str(caught.value)
    assert message.endswith("END") and len(message) < 4096 + 200


async def test_a_hanging_command_is_killed_with_its_children(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    marks = tmp_path / "marks"
    marks.mkdir()
    child = (
        "import time; "
        f"open({str(marks / 'child_ready')!r}, 'w').close(); "
        "time.sleep(2.5); "
        f"open({str(marks / 'child_survived')!r}, 'w').close()"
    )
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                child=child,
                child_ready=str(marks / "child_ready"),
                started=str(marks / "started"),
                sleep=2.5,
                survived=str(marks / "survived"),
            )
        },
        timeout_s=1.5,
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    began = time.monotonic()
    with pytest.raises(AcquisitionFailed, match=r"^timeout$"):
        await resolver.prepare(beatport_track())
    assert time.monotonic() - began < 1.5 + 12  # killed, not waited out
    assert (marks / "started").exists() and (marks / "child_ready").exists()

    await asyncio.sleep(2.0)  # past the moment both would have written "survived"
    assert not (marks / "survived").exists()
    assert not (marks / "child_survived").exists()
    assert leftover_work_dirs(cache) == []


async def test_cancelling_prepare_kills_the_command(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    started, survived = tmp_path / "started", tmp_path / "survived"
    settings = CommandSettings(
        commands={"beatport": tool.argv(started=str(started), sleep=2.0, survived=str(survived))}
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    task = asyncio.create_task(resolver.prepare(beatport_track()))
    await wait_for_file(started)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await asyncio.sleep(2.3)
    assert not survived.exists()
    assert leftover_work_dirs(cache) == []


async def test_a_helper_holding_the_pipes_does_not_hang_prepare(
    cache: AudioCache, tool: Tool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(command_module, "PIPE_DRAIN_S", 0.5)
    ready = tmp_path / "helper_ready"
    helper = f"import time; open({str(ready)!r}, 'w').close(); time.sleep(4)"
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                child=helper,
                child_ready=str(ready),
                share_pipes=True,
                files={"song.mp3": str(AUDIO / "tone.mp3")},
            )
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    began = time.monotonic()
    await resolver.prepare(beatport_track())
    assert time.monotonic() - began < 3.5  # did not wait for the helper to exit
    assert await cache.info("beatport:17000001") is not None


async def test_no_audio_produced(cache: AudioCache, tool: Tool, tmp_path: Path) -> None:
    empty = tmp_path / "empty.mp3"
    empty.write_bytes(b"")
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(files={"notes.txt": str(AUDIO / "tone.mp3")}),
            "youtube": tool.argv(files={"empty.mp3": str(empty)}),
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    with pytest.raises(NotAcquirable, match="command produced no audio file"):
        await resolver.prepare(beatport_track())
    with pytest.raises(NotAcquirable, match="no audio file Engine can take"):
        await resolver.prepare(Track(provider="youtube", key="x", title="T"))
    assert leftover_work_dirs(cache) == []


async def test_a_file_that_is_not_audio_is_not_stored(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={"beatport": tool.argv(files={"song.mp3": str(AUDIO / "tone.flac")})}
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    with pytest.raises(NotAcquirable, match="not a playable mp3 file"):
        await resolver.prepare(beatport_track())
    assert leftover_work_dirs(cache) == []


async def test_template_problems_are_logged_once(
    cache: AudioCache, tool: Tool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    settings = CommandSettings(
        commands={
            "beatport": tool.argv("{nope}"),
            "youtube": ["definitely-not-a-real-program-4711", "{key}"],
        }
    )
    with caplog.at_level(logging.WARNING):
        resolver = await start_resolver(settings, cache, tmp_path)
        for _ in range(2):
            with pytest.raises(NotAcquirable, match=r"\{nope\}"):
                await resolver.prepare(beatport_track())
            with pytest.raises(NotAcquirable, match="command not found"):
                await resolver.prepare(Track(provider="youtube", key="x", title="T"))
    messages = [r.getMessage() for r in caplog.records]
    assert sum("{nope}" in m for m in messages) == 1
    assert sum("command not found" in m for m in messages) == 1
    assert leftover_work_dirs(cache) == []


async def test_missing_values_and_unsafe_values_are_not_acquirable(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    settings = CommandSettings(
        commands={
            "beatport": tool.argv("{isrc}"),
            "youtube": tool.argv("{title}", files={"song.mp3": str(AUDIO / "tone.mp3")}),
        }
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    with pytest.raises(NotAcquirable, match="has no isrc"):
        await resolver.prepare(beatport_track(isrc=None))
    with pytest.raises(NotAcquirable, match="option"):
        await resolver.prepare(Track(provider="youtube", key="x", title="--exec=calc"))
    assert leftover_work_dirs(cache) == []


async def test_unconfigured_provider_or_no_cache(tool: Tool, tmp_path: Path) -> None:
    settings = CommandSettings(commands={"beatport": tool.argv()})
    resolver = await start_resolver(settings, None, tmp_path)
    assert not resolver.handles(Track(provider="spotify", key="x", title="T"))
    with pytest.raises(NotAcquirable, match="no command"):
        await resolver.prepare(Track(provider="spotify", key="x", title="T"))
    with pytest.raises(NotAcquirable, match="audio cache"):
        await resolver.prepare(beatport_track())

    unconfigured = CommandResolver()
    await unconfigured.start(make_resolver_context("command", ResolveConfig(), tmp_path / "d"))
    assert not unconfigured.handles(beatport_track())


@pytest.mark.skipif(sys.platform != "win32", reason="Windows runs batch files through cmd.exe")
async def test_batch_files_are_refused_on_windows(cache: AudioCache, tmp_path: Path) -> None:
    batch = tmp_path / "download.cmd"
    batch.write_text("@echo off\r\necho %1\r\n", encoding="utf-8")
    settings = CommandSettings(commands={"beatport": [str(batch), "{title}"]})
    resolver = await start_resolver(settings, cache, tmp_path)
    with pytest.raises(NotAcquirable, match="batch file"):
        await resolver.prepare(beatport_track())


async def test_max_parallel_runs_commands_one_at_a_time(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    journal = tmp_path / "journal.txt"
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                journal=str(journal), sleep=0.3, files={"song.mp3": str(AUDIO / "tone.mp3")}
            )
        },
        max_parallel=1,
    )
    resolver = await start_resolver(settings, cache, tmp_path)

    await asyncio.gather(
        resolver.prepare(beatport_track(key="1")),
        resolver.prepare(beatport_track(key="2")),
        resolver.prepare(beatport_track(key="3")),
    )

    assert journal.read_text(encoding="utf-8").split() == ["start", "end"] * 3
    for key in ("1", "2", "3"):
        assert await cache.info(f"beatport:{key}") is not None


async def test_output_dir_mode_takes_only_new_files(
    cache: AudioCache, tool: Tool, tmp_path: Path
) -> None:
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    old = downloads / "My Title (old).mp3"
    old.write_bytes((AUDIO / "tone.mp3").read_bytes())
    dump = tmp_path / "dump.json"
    settings = CommandSettings(
        commands={
            "beatport": tool.argv(
                "{out_dir}", files={"new.ogg": str(AUDIO / "tone.ogg")}, dump=str(dump)
            )
        },
        output_dir=downloads,
    )
    resolver = await start_resolver(settings, cache, tmp_path)
    t = beatport_track()

    await resolver.prepare(t)

    info = await cache.info(t.ref)
    assert info is not None and info.ext == "ogg"
    assert old.exists()  # untouched, and not mistaken for the new download
    assert not (downloads / "new.ogg").exists()  # moved into the cache
    assert Path(read_json(dump)["cwd"]) == downloads.resolve()
    assert Path(read_json(dump)["args"][0]) == downloads.resolve()


class RecordingCache:
    """An AudioCacheAPI that only records ``store()`` calls."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.stored: list[dict[str, Any]] = []

    def work_dir(self) -> Path:
        return Path(tempfile.mkdtemp(dir=self.root))

    async def store(
        self,
        track_ref: str,
        file: Path,
        *,
        ext: AudioExt,
        source: str,
        via: str,
        confidence: float = 1.0,
        meta: Any = None,
    ) -> CachedAudio:
        size = await asyncio.to_thread(os.path.getsize, file)
        self.stored.append(
            {"ref": track_ref, "name": file.name, "ext": ext, "source": source, "via": via}
        )
        return CachedAudio(
            sha256="0" * 64,
            path=file,
            size=size,
            ext=ext,
            source=source,
            acquired_at=datetime.now(UTC),
        )


async def test_store_is_called_with_the_resolver_and_tool_names(tool: Tool, tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    fake = RecordingCache(work)
    settings = CommandSettings(
        commands={"beatport": tool.argv(files={"Track.MP4": str(AUDIO / "tone.m4a")})}
    )
    resolver = await start_resolver(settings, fake, tmp_path)

    await resolver.prepare(beatport_track())

    assert fake.stored == [
        {
            "ref": "beatport:17000001",
            "name": "Track.MP4",
            "ext": "m4a",
            "source": f"command:{Path(sys.executable).name}",
            "via": "command",
        }
    ]
    assert list(work.iterdir()) == []
