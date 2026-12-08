"""The beatportdl resolver (hub/resolve/beatportdl.py), driven against a fake beatportdl.

The fake (FAKE_BEATPORTDL below) is a Python script run with ``sys.executable`` that
behaves like beatportdl v1.0.7 and its main branch wherever the hub depends on them: where
it looks for its config and token cache, how it validates the config, logs in, parses its
arguments, names the file it downloads, reports errors and ends at the end of stdin. Every
test runs the same on Windows and POSIX, except the one that needs a real executable for
the private copy (POSIX: a script with a shebang); the program discovery for each OS is
tested with ``os.name``, ``sys.platform`` and ``shutil.which`` patched.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import os
import re
import shutil
import sys
import time
from collections.abc import AsyncIterator, Callable
from importlib.metadata import entry_points
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig, ResolveConfig
from hub.core.background import BackgroundTasks
from hub.core.models import Track
from hub.providers.base import SecretsView
from hub.resolve import beatportdl as bpdl
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import AcquisitionError, AcquisitionFailed, NotAcquirable
from hub.resolve.beatportdl import (
    BeatportDlResolver,
    BeatportDlSettings,
    ProgramNotFound,
    base_quality,
    beatport_track_id,
    build_config,
    classify,
    coerce_settings,
    default_program_names,
    find_program,
    hub_options,
    output_lines,
    private_copy,
    read_report,
    track_url,
    yaml_quote,
)
from hub.resolve.chain import _NOTE_PART_CHARS, PrepareOutcome, ResolverChain
from hub.storage.db import Database
from hub.storage.secrets import SECRETS_FILE, SecretsStore
from tests.fakes import FakeClock, MemorySecrets, make_resolver_context, thread_runner

AUDIO = Path(__file__).parent / "fixtures" / "audio"
USERNAME = "dj-user@example.com"
# Quotes, a backslash, YAML syntax, non-ASCII and a character outside the BMP.
PASSWORD = 'pä$$ "word" \\ with: yaml # chars 🎧'
TRACK_ID = "17000001"

FAKE_BEATPORTDL = r'''
"""A stand-in for beatportdl (https://github.com/unspok3n/beatportdl) in the hub's tests.

It does what the hub relies on, the way cmd/beatportdl does in v1.0.7 and on main:

- beatportdl-config.yml and beatportdl-credentials.json are looked up in the working
  directory, then next to the executable (this script's directory); FAKE_BPDL_MODE=1.0.7
  looks next to the executable first, as v1.0.7 does. No config: the interactive setup.
- The config is validated like config.Parse: a problem prints "load config: ..." and
  "Press enter to exit", then exits with status 1 at the end of stdin.
- A cached token is used when its login_id (FNV-1a 64 of "username:password") matches;
  otherwise it prints "Logging in" and writes a new token into the cache file.
- Flags: -q only (not in 1.0.7, which rejects it like any unknown flag, status 2).
  Arguments are URLs, or .txt files of URLs.
- A track URL is saved as <downloads_directory>/<track_file_template rendered and
  sanitized like Track.Filename><.flac or .m4a>, with "Downloading ..." and "Finished
  downloading ..." when show_progress is false; errors print as
  "[<url>] <step>: <error>" and the run goes on.
- Then it asks for the next URL and stops at the end of stdin: status 0, or, in 1.0.7
  mode, "Error reading input string: EOF" and status 1.

FAKE_BPDL_SCENARIO chooses what happens to the track, FAKE_BPDL_AUDIO is the directory of
the tone.* fixtures, FAKE_BPDL_DUMP collects one JSON line per finished run and
FAKE_BPDL_MARKS receives marker files.
"""
import json
import os
import re
import shutil
import sys
import time
import uuid
from urllib.parse import urlsplit

HERE = os.path.dirname(os.path.abspath(__file__))
MODE = os.environ.get("FAKE_BPDL_MODE", "main")
SCENARIO = os.environ.get("FAKE_BPDL_SCENARIO", "ok")
AUDIO = os.environ.get("FAKE_BPDL_AUDIO", "")
DUMP = os.environ.get("FAKE_BPDL_DUMP")
MARKS = os.environ.get("FAKE_BPDL_MARKS")
SLEEP = float(os.environ.get("FAKE_BPDL_SLEEP", "30"))
CONFIG = "beatportdl-config.yml"
CACHE = "beatportdl-credentials.json"
DEFAULTS = {
    "username": "",
    "password": "",
    "quality": "lossless",
    "show_progress": True,
    "write_error_log": False,
    "max_global_workers": 15,
    "max_download_workers": 15,
    "downloads_directory": "",
    "sort_by_context": False,
    "track_exists": "update",
    "track_number_padding": 2,
    "track_file_template": "{number}. {artists} - {name} ({mix_name})",
    "whitespace_character": "",
    "artists_limit": 3,
    "artists_short_form": "VA",
    "key_system": "standard-short",
    "cover_size": "1400x1400",
    "fix_tags": True,
    "proxy": "",
}
TRACK = {
    "name": "Shine On",
    "mix_name": "Extended Mix",
    "slug": "shine-on",
    "artists": ["Artist A", "Artist B"],
    "number": 3,
    "track_count": 12,
    "bpm": 122,
    "genre": "Melodic House & Techno",
    "isrc": "GBAAA2600001",
    "label": "Some Label",
}
QUALITIES = {
    "lossless": (".flac", "tone.flac", "FLAC"),
    "high": (".m4a", "tone.m4a", "AAC 256kbps"),
    "medium": (".m4a", "tone.m4a", "AAC 128kbps"),
    "medium-hls": (".m4a", "tone.m4a", "AAC 128kbps - HLS"),
}
TRACK_ERRORS = {
    "not_found": ("fetch track", "request failed with status code: 404 - No Track matches the given query."),
    "territory": ("fetch track", "request failed with status code: 403 - Territory Restricted."),
    "no_permission": ("handle track", "save track: request failed with status code: 403 - You do not have permission to perform this action."),
    "quality_unavailable": ("handle track", "save track: request failed with status code: 400 - Requested quality is not available"),
    "offline": ("fetch track", 'request failed: Get "https://api.beatport.com/v4/catalog/tracks/{id}/": dial tcp: lookup api.beatport.com: no such host'),
    "server_error": ("fetch track release", "request failed with status code: 503 - Service Unavailable"),
    "throttled": ("handle track", "save track: request failed with status code: 429 - Request was throttled. Expected available in 120 seconds."),
    "cut_short": ("handle track", "save track: unexpected EOF"),
    "relogin_refused": ("fetch track", "invalid token and authorization error: login: request failed with status code: 403"),
}
record = {"argv": sys.argv[1:], "cwd": os.getcwd(), "mode": MODE, "scenario": SCENARIO}


def say(text="", end="\n", stream=None):
    stream = stream or sys.stdout
    stream.write(text + end)
    stream.flush()


def finish(code):
    if DUMP:
        with open(DUMP, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")
    sys.exit(code)


def mark(name):
    if MARKS:
        open(os.path.join(MARKS, name), "w").close()


def get_line():
    line = sys.stdin.readline()
    if not line:
        if MODE == "1.0.7":
            say("Error reading input string: EOF")
            finish(1)
        finish(0)
    return line.rstrip("\r\n")


def pause():
    say("\nPress enter to exit")
    sys.stdin.readline()
    finish(1)


def find_file(name):
    places = [os.path.join(os.getcwd(), name), os.path.join(HERE, name)]
    if MODE == "1.0.7":
        places.reverse()
    for place in places:
        if os.path.exists(place):
            return place, True
    return os.path.join(HERE, name), False


# A YAML subset: top-level "key: scalar" lines. Nested blocks are noted, not read.
ESCAPES = {'"': '"', "\\": "\\", "/": "/", "n": "\n", "t": "\t", "r": "\r", "0": "\0", " ": " "}
KEY_RE = re.compile(r"""^(?:"([^"\\]*)"|'([^']*)'|([A-Za-z_][\w-]*))[ \t]*:(?:[ \t]+(.*))?$""")


def closing_quote(text):
    i = 1
    while i < len(text):
        if text[i] == "\\":
            i += 2
        elif text[i] == '"':
            return i
        else:
            i += 1
    raise ValueError("found unexpected end of stream")


def unescape(body):
    out, i = [], 0
    while i < len(body):
        ch = body[i]
        if ch != "\\":
            out.append(ch)
            i += 1
        elif body[i + 1] in ESCAPES:
            out.append(ESCAPES[body[i + 1]])
            i += 2
        elif body[i + 1] in "xuU":
            width = {"x": 2, "u": 4, "U": 8}[body[i + 1]]
            out.append(chr(int(body[i + 2 : i + 2 + width], 16)))
            i += 2 + width
        else:
            raise ValueError("found unknown escape character while parsing a quoted scalar")
    return "".join(out)


def scalar(raw):
    raw = raw.strip()
    if raw.startswith('"'):
        return unescape(raw[1 : closing_quote(raw)])
    if raw.startswith("'"):
        return raw[1 : raw.rindex("'")].replace("''", "'")
    raw = re.sub(r"\s+#.*$", "", raw)
    if raw in ("true", "false"):
        return raw == "true"
    if re.fullmatch(r"-?[0-9]+", raw):
        return int(raw)
    return raw


def load_config(path):
    values, nested = {}, []
    with open(path, encoding="utf-8-sig") as fh:  # yaml.v2 takes a BOM and CRLF too
        text = fh.read()
    for line in text.splitlines():
        if not line.strip() or line.lstrip().startswith("#") or line[0] in " \t-":
            continue
        match = KEY_RE.match(line)
        if match is None:
            raise ValueError("yaml: could not find expected ':'")
        key = next(g for g in match.groups()[:3] if g is not None)
        if match.group(4) is None or not match.group(4).strip():
            nested.append(key)  # a block such as tag_mappings follows
        else:
            values[key] = scalar(match.group(4))  # a later duplicate wins, as in yaml.v2
    return values, nested


def setup():
    path, exists = find_file(CONFIG)
    if not exists:
        say("Config file not found, creating a new one: " + path)
        say("Username: ", end="")
        get_line()
        finish(0)
    try:
        values, nested = load_config(path)
    except (OSError, ValueError) as exc:
        say(f"load config: failed to decode config file: {exc}")
        pause()
    cfg = dict(DEFAULTS)
    cfg.update(values)
    record.update(config_path=path, config=cfg, nested=nested)
    if not cfg["username"] or not cfg["password"]:
        say("load config: username or password is not provided")
        pause()
    if cfg["quality"] == "medium-hls" and os.environ.get("FAKE_BPDL_FFMPEG") != "1":
        say("load config: ffmpeg not found")
        pause()
    if cfg["key_system"] not in ("standard", "standard-short", "openkey", "camelot"):
        say("load config: invalid key system")
        pause()
    if not cfg["downloads_directory"]:
        say("load config: no downloads directory provided")
        pause()
    if cfg["track_exists"] not in ("error", "skip", "overwrite", "update"):
        say("load config: invalid track exists behavior")
        pause()
    return cfg, find_file(CACHE)[0]


def login_id(cfg):
    value = 0xCBF29CE484222325
    for byte in f"{cfg['username']}:{cfg['password']}".encode():
        value = ((value ^ byte) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return value.to_bytes(8, "big").hex()


def authenticate(cfg, cache_path):
    record["cache_path"] = cache_path
    try:
        with open(cache_path, encoding="utf-8") as fh:
            cached = json.load(fh)
        valid = isinstance(cached, dict) and cached.get("login_id") == login_id(cfg)
    except (OSError, ValueError):
        valid = False
    record["logged_in"] = not valid
    if valid:
        return
    say("Logging in")
    failures = {
        "bad_login": "login: request failed with status code: 403",
        "login_offline": 'login: request failed: Post "https://api.beatport.com/v4/auth/login/": dial tcp: lookup api.beatport.com: no such host',
        "echo_password": "login: request failed with status code: 400 - wrong password " + cfg["password"],
    }
    if SCENARIO in failures:
        say("beatport: " + failures[SCENARIO])
        pause()
    token = {
        "access_token": "fake-access-" + uuid.uuid4().hex,
        "refresh_token": "fake-refresh-" + uuid.uuid4().hex,
        "expires_in": 36000,
        "token_type": "Bearer",
        "scope": "app:locker user:dj",
        "login_id": login_id(cfg),
        "issued_at": int(time.time()),
    }
    with open(cache_path, "w", encoding="utf-8") as fh:
        json.dump(token, fh, indent=1)


def parse_args():
    args, quit_after = sys.argv[1:], False
    while args and args[0].startswith("-") and args[0] != "-":
        flag = args.pop(0)
        if flag == "--":
            break
        if flag in ("-q", "--q") and MODE != "1.0.7":
            quit_after = True
            continue
        say("flag provided but not defined: " + flag, stream=sys.stderr)
        say("Usage of beatportdl:", stream=sys.stderr)
        finish(2)
    urls = []
    for arg in args:
        if arg.endswith(".txt"):
            with open(arg, encoding="utf-8") as fh:
                urls += [line.strip() for line in fh if line.strip()]
        else:
            urls.append(arg)
    return urls, quit_after


def parse_url(url):
    parts = urlsplit(url)
    if parts.netloc not in ("www.beatport.com", "api.beatport.com"):
        return None, "invalid url"
    segments = parts.path.strip("/").split("/")
    if len(segments) > 1 and len(segments[0]) == 2:
        segments = segments[1:]
        if segments[0] == "catalog":
            segments = segments[1:]
    index = {"track": 2, "tracks": 1}.get(segments[0])
    if index is None or index + 1 > len(segments):
        return None, "invalid url"
    if not segments[index].isdigit():
        return None, f'invalid id: strconv.ParseInt: parsing "{segments[index]}": invalid syntax'
    return int(segments[index]), None


def for_path(text):
    return " ".join(text.replace("\\", "").replace("/", "").split())


def sanitize_path(name, whitespace):
    name = name.encode("utf-8")[:250].decode("utf-8", "ignore")
    for ch in '<>:"|?*':
        name = name.replace(ch, "")
    if whitespace:
        name = name.replace(" ", whitespace)
    return " ".join(name.split())


def file_name(track_id, cfg):
    artists = TRACK["artists"]
    shown = ", ".join(artists)
    if cfg["artists_short_form"] and len(artists) > cfg["artists_limit"]:
        shown = cfg["artists_short_form"]
    padding = cfg["track_number_padding"] or len(str(TRACK["track_count"]))
    values = {
        "id": str(track_id),
        "name": for_path(TRACK["name"]),
        "slug": TRACK["slug"],
        "mix_name": for_path(TRACK["mix_name"]),
        "artists": for_path(shown),
        "remixers": "",
        "number": str(TRACK["number"]).zfill(padding),
        "bpm": str(TRACK["bpm"]),
        "genre": for_path(TRACK["genre"]),
        "isrc": TRACK["isrc"],
        "label": for_path(TRACK["label"]),
    }
    rendered = re.sub(
        r"\{(\w+)\}",
        lambda m: values.get(m.group(1), m.group(0)),
        cfg["track_file_template"],
        flags=re.ASCII,
    )
    return sanitize_path(rendered, cfg["whitespace_character"])


def info_line(shown):
    return f"{TRACK['name']} ({TRACK['mix_name']}) [{shown}]"


def save_track(track_id, cfg):
    ext, source, shown = QUALITIES[cfg["quality"]]
    template = cfg
    if SCENARIO == "unsupported":
        ext, source = ".opus", "tone.ogg"
    if SCENARIO == "ignore_template":
        template = dict(cfg, track_file_template=DEFAULTS["track_file_template"])
    directory = cfg["downloads_directory"]
    os.makedirs(directory, exist_ok=True)
    path = f"{directory}/{file_name(track_id, template)}{ext}"
    record["saved_to"] = path
    if not cfg["show_progress"]:
        say("Downloading " + info_line(shown))
    if SCENARIO == "corrupt":
        with open(path, "wb") as fh:
            fh.write(b"this is not audio " * 64)
    else:
        shutil.copyfile(os.path.join(AUDIO, source), path)
    if not cfg["show_progress"]:
        say("Finished downloading " + info_line(shown))


def write_partial(track_id, cfg, size=None):
    directory = cfg["downloads_directory"]
    os.makedirs(directory, exist_ok=True)
    with open(os.path.join(AUDIO, "tone.flac"), "rb") as src:
        data = src.read() if size is None else src.read(size)
    with open(f"{directory}/{track_id}.flac", "wb") as fh:
        fh.write(data)


def handle_url(url, cfg):
    track_id, problem = parse_url(url)
    if problem:
        say(f"[{url}] parse url: {problem}")
        return
    if SCENARIO in TRACK_ERRORS:
        step, error = TRACK_ERRORS[SCENARIO]
        say(f"[{url}] {step}: {error.format(id=track_id)}")
        return
    if SCENARIO == "slow":
        time.sleep(float(os.environ.get("FAKE_BPDL_SLEEP", "0.5")))
    if SCENARIO == "hang":
        write_partial(track_id, cfg, size=4096)
        say("Downloading " + info_line("FLAC"))
        mark("started")
        time.sleep(SLEEP)
        mark("survived")
        return
    if SCENARIO == "crash":
        write_partial(track_id, cfg)
        for line in (
            "panic: runtime error: invalid memory address or nil pointer dereference",
            "[signal 0xc0000005 code=0x0 addr=0x0 pc=0x0]",
            "",
            "goroutine 7 [running]:",
            "main.(*application).saveTrack(...)",
        ):
            say(line, stream=sys.stderr)
        finish(2)
    if SCENARIO == "no_file":
        say("Downloading " + info_line("FLAC"))
        say("Finished downloading " + info_line("FLAC"))
        return
    save_track(track_id, cfg)
    if SCENARIO == "tag_error":
        say(f"[{url}] handle track: tag track: taglib: file save failed")


def main():
    sys.stdout.reconfigure(encoding="utf-8")  # Go writes UTF-8, whatever the console
    sys.stderr.reconfigure(encoding="utf-8")
    cfg, cache_path = setup()
    authenticate(cfg, cache_path)
    urls, quit_after = parse_args()
    record["urls"] = urls
    while True:
        if not urls:
            say("Enter url or search query: ", end="")
            line = get_line()
            urls = [line] if line else []
            continue
        for url in urls:
            handle_url(url, cfg)
        if quit_after:
            finish(0)
        urls = []


if __name__ == "__main__":
    main()
'''


# --------------------------------------------------------------------------------------
# Helpers and fixtures
# --------------------------------------------------------------------------------------


@dataclasses.dataclass
class FakeTool:
    root: Path  # the "install" directory: the fake's executable directory
    script: Path
    dump: Path
    marks: Path
    monkeypatch: pytest.MonkeyPatch

    @property
    def argv(self) -> list[str]:
        return [sys.executable, str(self.script)]

    def scenario(self, name: str, *, mode: str = "main", sleep: float | None = None) -> None:
        self.monkeypatch.setenv("FAKE_BPDL_SCENARIO", name)
        self.monkeypatch.setenv("FAKE_BPDL_MODE", mode)
        if sleep is not None:
            self.monkeypatch.setenv("FAKE_BPDL_SLEEP", str(sleep))

    def runs(self) -> list[dict[str, Any]]:
        if not self.dump.exists():
            return []
        text = self.dump.read_text(encoding="utf-8")
        return [json.loads(line) for line in text.splitlines() if line]


@pytest.fixture
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeTool:
    return make_fake_tool(tmp_path, monkeypatch)


def make_fake_tool(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeTool:
    """The fake beatportdl, installed under ``tmp_path`` (also used by test_bpmatch.py)."""
    root = tmp_path / "beatportdl-install"
    root.mkdir()
    script = root / "beatportdl.py"
    script.write_text(FAKE_BEATPORTDL, encoding="utf-8")
    marks = tmp_path / "marks"
    marks.mkdir()
    dump = tmp_path / "runs.jsonl"
    for name in [n for n in os.environ if n.startswith(("FAKE_BPDL_", "BEATPORTDL_"))]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("FAKE_BPDL_AUDIO", str(AUDIO))
    monkeypatch.setenv("FAKE_BPDL_DUMP", str(dump))
    monkeypatch.setenv("FAKE_BPDL_MARKS", str(marks))
    return FakeTool(root, script, dump, marks, monkeypatch)


@pytest.fixture
async def cache(tmp_path: Path) -> AsyncIterator[AudioCache]:
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    c = AudioCache(db, tmp_path / "audio", FakeClock(), auto_gc=False, tag_files=False)
    await c.start()
    try:
        yield c
    finally:
        await c.close()
        await db.close()


def credentials() -> MemorySecrets:
    return MemorySecrets({"username": USERNAME, "password": PASSWORD})


_DEFAULT: Any = object()


async def start_resolver(
    tmp_path: Path, cache: Any, *, secrets: Any = _DEFAULT, **settings: Any
) -> BeatportDlResolver:
    ctx = dataclasses.replace(
        make_resolver_context("beatportdl", ResolveConfig(), tmp_path / "data"),
        settings=BeatportDlSettings(**settings),
        audio_cache=cache,
        secrets=credentials() if secrets is _DEFAULT else secrets,
    )
    resolver = BeatportDlResolver()
    await resolver.start(ctx)
    return resolver


def bp_track(key: str = TRACK_ID, **overrides: Any) -> Track:
    fields: dict[str, Any] = {
        "provider": "beatport",
        "key": key,
        "title": "Shine On",
        "artists": ["Artist A", "Artist B"],
        "mix": "Extended Mix",
        "web_url": f"https://www.beatport.com/track/shine-on/{key}",
        "extras": {"slug": "shine-on"},
    }
    fields.update(overrides)
    return Track(**fields)


def real(path: str | Path) -> Path:
    return Path(os.path.realpath(path))


def leftovers(tmp_path: Path, cache: AudioCache) -> list[Path]:
    """Job directories (they hold the password) and download directories still around."""
    jobs = tmp_path / "data" / "jobs"
    found = list(jobs.iterdir()) if jobs.exists() else []
    return found + list((cache.root / ".work").iterdir())


def fake_module() -> dict[str, Any]:
    """The fake's functions, loaded without running it (for its YAML reader)."""
    namespace: dict[str, Any] = {"__name__": "fake_beatportdl", "__file__": "fake.py"}
    exec(compile(FAKE_BEATPORTDL, "fake_beatportdl.py", "exec"), namespace)
    return namespace


async def wait_for_file(path: Path, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not await asyncio.to_thread(path.exists):
        if time.monotonic() > deadline:
            raise AssertionError(f"{path.name} never appeared")
        await asyncio.sleep(0.02)


def which_from(found: dict[str, str]) -> Callable[..., str | None]:
    def which(cmd: str, mode: int = os.F_OK | os.X_OK, path: str | None = None) -> str | None:
        return found.get(cmd)

    return which


# --------------------------------------------------------------------------------------
# Settings, discovery, config files (no processes)
# --------------------------------------------------------------------------------------


def test_entry_point_is_registered() -> None:
    (ep,) = [ep for ep in entry_points(group="hub.resolvers") if ep.name == "beatportdl"]
    assert ep.load() is BeatportDlResolver
    assert BeatportDlResolver.id == "beatportdl"
    assert BeatportDlResolver.config_model is BeatportDlSettings


def test_settings_validation() -> None:
    s = BeatportDlSettings()
    assert (s.binary, s.quality, s.isolate, s.config_file) == (None, None, True, None)
    assert s.timeout_s == 600 and s.max_parallel == 1
    assert BeatportDlSettings(binary=["python3", "/opt/w.py"], quality="high").quality == "high"
    invalid: list[dict[str, Any]] = [
        {"binary": ""},
        {"binary": []},
        {"binary": [" ", "x"]},
        {"quality": "ultra"},
        {"timeout_s": 0},
        {"max_parallel": 0},
        {"qualiti": "high"},  # typos are refused
    ]
    for bad in invalid:
        with pytest.raises(ValueError):
            BeatportDlSettings.model_validate(bad)
    assert "pr0xy-pass" not in repr(BeatportDlSettings(proxy="http://u:pr0xy-pass@h:3128"))
    assert coerce_settings(None) == BeatportDlSettings()
    assert coerce_settings({"quality": "medium"}).quality == "medium"
    with pytest.raises(TypeError):
        coerce_settings(["not", "a", "table"])


def test_program_discovery_on_windows() -> None:
    asset = r"C:\Tools\beatportdl-windows-amd64.exe"
    plain = r"C:\Program Files\beatportdl\beatportdl.exe"
    results: dict[str, Any] = {}
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(os, "name", "nt")
        mp.setattr(sys, "platform", "win32")
        results["names"] = default_program_names()
        mp.setattr(shutil, "which", which_from({"beatportdl-windows-amd64.exe": asset}))
        results["asset"] = find_program(None)
        mp.setattr(
            shutil, "which", which_from({"beatportdl.exe": plain, bpdl.WINDOWS_ASSET: asset})
        )
        results["plain"] = find_program(None)
        mp.setattr(shutil, "which", which_from({}))
        with pytest.raises(ProgramNotFound) as missing:
            find_program(None)
        mp.setattr(shutil, "which", which_from({"bpdl.cmd": r"C:\x\bpdl.cmd"}))
        with pytest.raises(ProgramNotFound) as batch:
            find_program("bpdl.cmd")
        mp.setattr(shutil, "which", which_from({"py": r"C:\Python\py.exe"}))
        results["argv"] = find_program(["py", r"C:\w\wrapper.py", "--flag"])
    assert results["names"] == ("beatportdl.exe", "beatportdl-windows-amd64.exe")
    assert results["asset"] == [os.path.abspath(asset)]
    assert results["plain"] == [os.path.abspath(plain)]  # beatportdl.exe comes first
    assert "beatportdl.exe, beatportdl-windows-amd64.exe" in str(missing.value)
    assert "batch file" in str(batch.value)
    assert results["argv"] == [os.path.abspath(r"C:\Python\py.exe"), r"C:\w\wrapper.py", "--flag"]


@pytest.mark.parametrize(
    ("platform_name", "machine", "expected"),
    [
        ("linux", "x86_64", ("beatportdl", "beatportdl-linux-amd64", "beatportdl-linux-arm64")),
        ("linux", "aarch64", ("beatportdl", "beatportdl-linux-arm64", "beatportdl-linux-amd64")),
        ("darwin", "arm64", ("beatportdl", "beatportdl-darwin-arm64", "beatportdl-darwin-amd64")),
        ("darwin", "x86_64", ("beatportdl", "beatportdl-darwin-amd64", "beatportdl-darwin-arm64")),
    ],
)
def test_program_discovery_on_linux_and_macos(
    platform_name: str, machine: str, expected: tuple[str, ...]
) -> None:
    asset = f"/opt/beatportdl/{expected[1]}"
    home_binary = os.path.expanduser("~/bin/beatportdl")
    results: dict[str, Any] = {}
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(os, "name", "posix")
        mp.setattr(sys, "platform", platform_name)
        mp.setattr(bpdl.platform, "machine", lambda: machine)
        results["names"] = default_program_names()
        mp.setattr(shutil, "which", which_from({expected[1]: asset, expected[2]: "/x/other"}))
        results["asset"] = find_program(None)
        mp.setattr(shutil, "which", which_from({home_binary: home_binary}))
        results["home"] = find_program("~/bin/beatportdl")
        mp.setattr(shutil, "which", which_from({"run.cmd": "/opt/run.cmd"}))
        results["cmd"] = find_program("run.cmd")  # only Windows refuses batch files
        mp.setattr(shutil, "which", which_from({}))
        with pytest.raises(ProgramNotFound) as missing:
            find_program(None)
    assert results["names"] == expected
    assert results["asset"] == [os.path.abspath(asset)]
    assert results["home"] == [os.path.abspath(home_binary)]
    assert results["cmd"] == [os.path.abspath("/opt/run.cmd")]
    assert ", ".join(expected) in str(missing.value)


def test_program_discovery_for_real() -> None:
    assert find_program(sys.executable) == [os.path.abspath(sys.executable)]
    program = find_program([sys.executable, "/abs/script.py"])
    assert program == [os.path.abspath(sys.executable), "/abs/script.py"]
    with pytest.raises(ProgramNotFound, match="was not found"):
        find_program("no-such-beatportdl-anywhere")


@pytest.mark.skipif(os.name == "nt", reason="execute permissions are a POSIX thing")
def test_a_binary_without_the_execute_bit_gets_a_hint(tmp_path: Path) -> None:
    binary = tmp_path / "beatportdl-linux-amd64"
    binary.write_bytes(b"\x7fELF")
    binary.chmod(0o644)
    with pytest.raises(ProgramNotFound, match=r"chmod \+x"):
        find_program(str(binary))


def test_private_copy_is_made_once_and_refreshed_when_the_source_changes(tmp_path: Path) -> None:
    install = tmp_path / "install"
    install.mkdir()
    source = install / "beatportdl-tool"
    source.write_bytes(b"v1")
    source.chmod(0o755)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("beatportdl-config.yml", "beatportdl-credentials.json"):
        (bin_dir / name).write_text("{}", encoding="utf-8")

    copy = Path(private_copy(str(source), bin_dir))
    assert copy == bin_dir / "beatportdl-tool" and copy.read_bytes() == b"v1"
    # beatportdl would read these before the hub's own (1.0.7 looks there first)
    assert not (bin_dir / "beatportdl-config.yml").exists()
    assert not (bin_dir / "beatportdl-credentials.json").exists()
    if os.name != "nt":
        assert os.access(copy, os.X_OK)

    copy.write_bytes(b"x1")  # same size: proves the next call does not copy again
    assert private_copy(str(source), bin_dir) == str(copy)
    assert copy.read_bytes() == b"x1"

    source.write_bytes(b"version 2")  # an update of beatportdl
    assert Path(private_copy(str(source), bin_dir)).read_bytes() == b"version 2"
    source.write_bytes(b"version 3!")
    # A run may be using the copy (Windows cannot replace it then): keep it for now.
    assert Path(private_copy(str(source), bin_dir, refresh=False)).read_bytes() == b"version 2"

    other = install / "beatportdl-linux-amd64"
    other.write_bytes(b"another one")
    replaced = Path(private_copy(str(other), bin_dir))
    assert replaced.name == "beatportdl-linux-amd64"
    assert not (bin_dir / "beatportdl-tool").exists()  # the older copy is gone


@pytest.mark.parametrize(
    "value",
    [
        "plain",
        'q"uote',
        "back\\slash",
        "C:\\Users\\Me\\Music",
        "tab\tnew\nline\r",
        "üñíçødé ✓",
        "emoji 🎧",
        "\x00\x07\x1b\x7f\x85\x9f\u2028\u2029\ufeff\ufffe",
        "# not a comment",
        "key: value - [x] {y}",
        "{id}",
        "",
        PASSWORD,
    ],
)
def test_yaml_quote_round_trips(value: str) -> None:
    quoted = yaml_quote(value)
    assert json.loads(quoted) == value  # a JSON string too
    assert fake_module()["scalar"](quoted) == value
    # Nothing YAML 1.1 (beatportdl's yaml.v2) would refuse or fold: no raw controls or breaks.
    assert not re.search(r"[\x00-\x1f\x7f-\x9f\u2028\u2029\ufeff\ufffe\uffff]", quoted)


def test_yaml_quote_refuses_lone_surrogates_without_echoing_them() -> None:
    with pytest.raises(ValueError) as caught:
        yaml_quote("secret\ud800")
    assert "secret" not in str(caught.value)


def test_build_config_keeps_the_users_options_and_replaces_the_hubs(tmp_path: Path) -> None:
    base = (
        "\ufeff# my beatportdl config\r\n"
        "username: me\r\n"
        'password: "old"\r\n'
        "quality: high\r\n"
        "downloads_directory: D:/Music/Beatport\r\n"
        "sort_by_context: true\r\n"
        "tag_mappings:\r\n"
        "   flac:\r\n"
        '      track_name: "TITLE"\r\n'
        "'track_file_template': \"{number}. {name}\"\r\n"
        "show_progress:\r\n"
        "  true\r\n"
        "key_system: camelot\r\n"
        "...\r\n"
    )
    options = {**hub_options(tmp_path / "dl"), "username": "hub-user"}
    text = build_config(options, base)
    lines = text.splitlines()

    assert "\r" not in text and "\ufeff" not in text
    assert lines[:2] == ["# my beatportdl config", 'password: "old"']
    assert "quality: high" in lines and "key_system: camelot" in lines
    assert ["tag_mappings:", "   flac:", '      track_name: "TITLE"'] == lines[3:6]
    assert "..." not in lines and "username: me" not in lines and "  true" not in lines
    for key in options:
        assert sum(line.startswith(f"{key}:") for line in lines) == 1, key
    assert f"username: {yaml_quote('hub-user')}" in lines
    assert base_quality(base) == "high" and base_quality(None) is None

    config = tmp_path / "beatportdl-config.yml"
    config.write_text(text, encoding="utf-8")
    values, nested = fake_module()["load_config"](str(config))
    assert values["downloads_directory"] == str(tmp_path / "dl")
    assert values["track_file_template"] == "{id}" and values["sort_by_context"] is False
    assert values["show_progress"] is False and values["password"] == "old"
    assert nested == ["tag_mappings"]


def test_track_ids_and_urls() -> None:
    assert track_url(bp_track(), TRACK_ID) == f"https://www.beatport.com/track/shine-on/{TRACK_ID}"
    localized = bp_track(extras={}, web_url=f"https://www.beatport.com/de/track/strobe/{TRACK_ID}")
    assert track_url(localized, TRACK_ID).endswith(f"/track/strobe/{TRACK_ID}")
    odd = bp_track(extras={"slug": "--evil slug?&x=1"}, web_url="https://elsewhere.example/t/1")
    assert track_url(odd, TRACK_ID) == f"https://www.beatport.com/track/track/{TRACK_ID}"
    assert beatport_track_id(bp_track(key="0042")) == "42"
    for key in ("abc", "", "-1", "0", "1234567890123456", "12 x"):
        with pytest.raises(NotAcquirable, match="not a Beatport track id"):
            beatport_track_id(bp_track(key=key))


# --------------------------------------------------------------------------------------
# Reading beatportdl's output (real messages, from its source and its issue tracker)
# --------------------------------------------------------------------------------------

URL = f"[https://www.beatport.com/track/shine-on/{TRACK_ID}]"
EOF_107 = "Enter url or search query: Error reading input string: EOF"


@pytest.mark.parametrize(
    ("lines", "error", "pattern"),
    [
        (
            [
                "Logging in",
                "beatport: login: request failed with status code: 403",
                "Press enter to exit",
            ],
            NotAcquirable,
            r"^login failed \(HTTP 403\); check the beatport.username",
        ),
        (
            ["beatport: login: invalid session cookie"],
            NotAcquirable,
            r"^login failed \(login: invalid session cookie\)",
        ),
        (
            ["beatport: authorize: invalid authorization code"],
            NotAcquirable,
            r"^login failed \(authorize: invalid authorization code\)",
        ),
        (
            [
                'beatport: login: request failed: Post "https://api.beatport.com/v4/auth/login/": dial tcp: i/o timeout'
            ],
            AcquisitionFailed,
            r"^cannot reach Beatport to log in",
        ),
        (
            ["beatport: login: request failed with status code: 502 - Bad Gateway"],
            AcquisitionFailed,
            r"^Beatport could not log in \(HTTP 502: Bad Gateway\)",
        ),
        (
            ["beatport: issue token: failed to write token to cache: open x: access is denied"],
            AcquisitionFailed,
            r"^beatportdl could not save its login token",
        ),
        (
            [
                f"{URL} fetch track: request failed with status code: 404 - No Track matches the given query."
            ],
            NotAcquirable,
            r"^not found on Beatport \(HTTP 404: No Track matches the given query\.\)",
        ),
        (
            [
                f"{URL} fetch track release: request failed with status code: 404 - No Release matches the given query."
            ],
            NotAcquirable,
            r"^not found on Beatport",
        ),
        (
            [f"{URL} fetch track: request failed with status code: 403 - Territory Restricted."],
            NotAcquirable,
            r"^not available in your territory \(HTTP 403",
        ),
        (
            [
                f"{URL} handle track: save track: request failed with status code: 403 - You do not have permission to perform this action."
            ],
            NotAcquirable,
            r"^your Beatport plan does not allow this download \(HTTP 403: You do not have permission",
        ),
        (
            [
                f"{URL} handle track: save track: request failed with status code: 400 - Requested quality is not available"
            ],
            NotAcquirable,
            r'^quality "lossless" is not available for this track or your Beatport plan',
        ),
        (
            [
                f'{URL} fetch track: request failed: Get "https://api.beatport.com/v4/catalog/tracks/1/": dial tcp: lookup api.beatport.com: no such host'
            ],
            AcquisitionFailed,
            r"^network error during fetch track",
        ),
        (
            [
                f"{URL} handle track: save track: read tcp 10.0.0.2:5050->1.2.3.4:443: wsarecv: An existing connection was forcibly closed by the remote host."
            ],
            AcquisitionFailed,
            r"^network error during handle track",
        ),
        (
            [f"{URL} handle track: save track: unexpected EOF"],
            AcquisitionFailed,
            r"^network error during handle track: save track: unexpected EOF",
        ),
        (
            [f"{URL} handle track: save track: bad status: 503 Service Unavailable"],
            AcquisitionFailed,
            r"^the download server answered 503 Service Unavailable",
        ),
        (
            [f"{URL} handle track: save track: bad status: 403 Forbidden"],
            AcquisitionFailed,
            r"^the download server answered 403 Forbidden",
        ),
        (
            [f"{URL} fetch track: request failed with status code: 500 - Server Error (500)"],
            AcquisitionFailed,
            r"^Beatport server error during fetch track \(HTTP 500",
        ),
        (
            [
                f"{URL} fetch track: invalid token and authorization error: login: request failed with status code: 403"
            ],
            NotAcquirable,
            r"^login failed \(HTTP 403\)",
        ),
        (
            [
                f"{URL} fetch track: request failed with status code: 401 - Authentication credentials were not provided."
            ],
            NotAcquirable,
            r"^login failed \(HTTP 401",
        ),
        (
            [f"{URL} handle track: save track: request failed with status code: 410 - Gone"],
            NotAcquirable,
            r"^Beatport refused handle track \(HTTP 410: Gone\)",
        ),
        (
            [f"{URL} handle track: save track: invalid stream quality: .mp3"],
            NotAcquirable,
            r"^Beatport offered a stream beatportdl cannot save",
        ),
        (
            [f"{URL} parse url: invalid url"],
            NotAcquirable,
            r"^beatportdl did not accept the track URL",
        ),
        (
            ["load config: username or password is not provided", "Press enter to exit"],
            NotAcquirable,
            r"^beatportdl has no Beatport username or password",
        ),
        (["load config: ffmpeg not found"], NotAcquirable, r'^quality "medium-hls" needs ffmpeg'),
        (
            [
                "load config: failed to decode config file: yaml: line 3: found unknown escape character"
            ],
            NotAcquirable,
            r"^beatportdl rejected its config: load config: failed to decode",
        ),
        (
            [
                "Config file not found, creating a new one: /x/beatportdl-config.yml",
                "Username: Error reading input string: EOF",
            ],
            NotAcquirable,
            r"^beatportdl did not find the hub's beatportdl-config\.yml",
        ),
        (
            ["flag provided but not defined: -q", "Usage of beatportdl:"],
            NotAcquirable,
            r"^beatportdl refused the run: flag provided but not defined: -q",
        ),
        (
            [
                "panic: runtime error: index out of range [0] with length 0",
                "",
                "goroutine 1 [running]:",
            ],
            AcquisitionFailed,
            r"^beatportdl crashed: panic: runtime error: index out of range",
        ),
        (
            ["runtime error: invalid memory address or nil pointer dereference" + EOF_107],
            AcquisitionFailed,
            r"^beatportdl crashed: runtime error",
        ),
        (
            [
                "Downloading Shine On (Extended Mix) [FLAC]",
                "Finished downloading Shine On (Extended Mix) [FLAC]",
                EOF_107,
            ],
            NotAcquirable,
            r"it read another beatportdl-config\.yml",
        ),
        ([EOF_107], NotAcquirable, r"^beatportdl finished without an audio file \(Enter url"),
    ],
)
def test_classify_maps_beatportdl_messages(
    lines: list[str], error: type[AcquisitionError], pattern: str
) -> None:
    raw = "\r\n".join(lines).encode("utf-8")
    result = classify(read_report(output_lines(raw)), quality="lossless", returncode=1)
    assert type(result) is error
    assert re.search(pattern, str(result)), str(result)


def test_classify_rate_limits_and_odd_exits() -> None:
    raw = (
        f"{URL} handle track: save track: request failed with status code: 429 -"
        " Request was throttled. Expected available in 42 seconds.\n"
    ).encode()
    limited = classify(read_report(output_lines(raw)), quality="lossless", returncode=1)
    assert isinstance(limited, AcquisitionFailed) and limited.retry_after == 42.0
    login = classify(
        read_report(output_lines(b"beatport: login: request failed with status code: 429\n")),
        quality="lossless",
        returncode=1,
    )
    assert isinstance(login, AcquisitionFailed) and login.retry_after == 900.0
    odd = classify(read_report(output_lines(b"something odd\n")), quality="high", returncode=3)
    assert isinstance(odd, AcquisitionFailed) and "exited with status 3" in str(odd)


def test_output_lines_handle_escapes_line_endings_and_secrets() -> None:
    stdout = (
        '\x1b[31mbeatport: login: wrong password pä$$ "word" for dj\x1b[0m\r\n'
        "Logging in\rRefreshing token\n\n"
        f"{URL} handle track: save track: download file: Get "
        '"https://dl.example/file.flac?Signature=abc&Key-Pair-Id=def": EOF\n'
    ).encode()
    lines = output_lines(stdout, b"panic: boom\r\n", redact=bpdl._redactor(['pä$$ "word"']))
    assert lines[0] == "beatport: login: wrong password *** for dj"
    assert lines[1:3] == ["Logging in", "Refreshing token"]
    assert "Signature" not in lines[3] and 'file.flac?…": EOF' in lines[3]
    assert lines[4] == "panic: boom"


# --------------------------------------------------------------------------------------
# Running the fake beatportdl
# --------------------------------------------------------------------------------------


async def test_prepare_downloads_the_track_and_stores_it(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    t = bp_track()
    assert resolver.handles(t)
    youtube = Track(provider="youtube", key="dQw4w9WgXcQ", title="x")
    assert resolver.handles(youtube) and resolver.is_fallback(youtube)  # a text match
    assert await resolver.resolve(t) is None  # the cache resolver serves the result

    with caplog.at_level(logging.DEBUG):
        await resolver.prepare(t)

    info = await cache.info(t.ref)
    # The default quality is "high": 256 kbps AAC in M4A, stored as delivered.
    assert info is not None and info.ext == "m4a"
    assert info.source == f"beatportdl:{TRACK_ID}"
    assert info.path.read_bytes() == (AUDIO / "tone.m4a").read_bytes()
    assert info.path.parent == cache.root / "beatport"
    assert info.path.name == f"Artist A, Artist B - Shine On (Extended Mix) [{TRACK_ID}].m4a"
    (run,) = fake.runs()
    assert run["argv"] == [f"https://www.beatport.com/track/shine-on/{TRACK_ID}"]  # no flags
    cwd = real(run["cwd"])
    assert cwd.parent == real(tmp_path / "data" / "jobs")
    assert real(run["config_path"]) == cwd / "beatportdl-config.yml"
    assert real(run["cache_path"]) == cwd / "beatportdl-credentials.json"
    config = run["config"]
    assert (config["username"], config["password"]) == (USERNAME, PASSWORD)
    assert config["quality"] == "high" and config["track_file_template"] == "{id}"
    assert config["show_progress"] is False and config["sort_by_context"] is False
    assert Path(config["downloads_directory"]).parent == cache.root / ".work"
    assert Path(run["saved_to"]).name == f"{TRACK_ID}.m4a"
    assert run["logged_in"] is True
    assert leftovers(tmp_path, cache) == []  # the per-run config held the password
    assert PASSWORD not in caplog.text
    token = json.loads((tmp_path / "data" / "beatportdl-credentials.json").read_text("utf-8"))
    assert token["access_token"].startswith("fake-access-")

    await resolver.prepare(t)  # already cached: beatportdl does not run again
    assert len(fake.runs()) == 1


async def test_the_login_token_is_kept_between_runs(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    secrets = credentials()
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, secrets=secrets)
    await resolver.prepare(bp_track("1"))
    await resolver.prepare(bp_track("2"))
    await secrets.set("password", "a new password")  # beatportdl logs in again
    await resolver.prepare(bp_track("3"))

    assert [run["logged_in"] for run in fake.runs()] == [True, False, True]
    for key in ("1", "2", "3"):
        assert await cache.info(f"beatport:{key}") is not None


async def test_quality_high_and_beatportdl_s_own_file_names(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("ignore_template")  # as if the {id} template were not honoured
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, quality="high")
    t = bp_track(title="Shine On")
    await resolver.prepare(t)

    info = await cache.info(t.ref)
    assert info is not None and info.ext == "m4a"
    (run,) = fake.runs()
    assert run["config"]["quality"] == "high"
    assert Path(run["saved_to"]).name == "03. Artist A, Artist B - Shine On (Extended Mix).m4a"


async def test_beatportdl_1_0_7_exits_with_status_1_after_a_good_run(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("ok", mode="1.0.7")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    await resolver.prepare(bp_track())
    assert await cache.info(f"beatport:{TRACK_ID}") is not None
    (run,) = fake.runs()
    assert run["mode"] == "1.0.7"


async def test_a_config_next_to_the_executable_in_1_0_7(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "users-own-downloads"
    (fake.root / "beatportdl-config.yml").write_text(
        f"username: me\npassword: pw\nshow_progress: false\n"
        f"downloads_directory: {yaml_quote(str(elsewhere))}\n",
        encoding="utf-8",
    )
    # An argv binary is never copied, so 1.0.7 reads the config next to the "executable".
    fake.scenario("ok", mode="1.0.7")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(NotAcquirable, match=r"it read another beatportdl-config\.yml"):
        await resolver.prepare(bp_track())
    assert [p.name for p in elsewhere.iterdir()] == [
        "03. Artist A, Artist B - Shine On (Extended Mix).flac"
    ]
    assert leftovers(tmp_path, cache) == []

    fake.scenario("ok", mode="main")  # newer builds read the working directory's first
    await resolver.prepare(bp_track())
    assert await cache.info(f"beatport:{TRACK_ID}") is not None


@pytest.mark.skipif(os.name == "nt", reason="needs a script that runs as an executable (shebang)")
async def test_isolate_runs_a_private_copy_away_from_the_users_files(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    executable = fake.root / "beatportdl"
    executable.write_text(f"#!{sys.executable}\n{FAKE_BEATPORTDL}", encoding="utf-8")
    executable.chmod(0o755)
    (fake.root / "beatportdl-config.yml").write_text(
        "username: me\npassword: pw\ndownloads_directory: /nonexistent\n", encoding="utf-8"
    )
    fake.scenario("ok", mode="1.0.7")  # 1.0.7 reads the executable's directory first

    resolver = await start_resolver(tmp_path, cache, binary=str(executable))
    await resolver.prepare(bp_track())

    assert await cache.info(f"beatport:{TRACK_ID}") is not None
    (run,) = fake.runs()
    assert Path(run["config_path"]).parent == Path(run["cwd"])  # the hub's, not the user's
    copy = tmp_path / "data" / "bin" / "beatportdl"
    assert copy.is_file() and os.access(copy, os.X_OK)


async def test_config_file_supplies_credentials_and_options(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    own = tmp_path / "my-beatportdl" / "beatportdl-config.yml"
    own.parent.mkdir()
    own.write_bytes(
        (
            "\ufeffusername: file-user\r\n"
            'password: "file pass"\r\n'
            "quality: high\r\n"
            "downloads_directory: D:/Music/Beatport\r\n"
            "key_system: camelot\r\n"
            "tag_mappings:\r\n"
            "   flac:\r\n"
            '      track_name: "TITLE"\r\n'
        ).encode()
    )
    resolver = await start_resolver(
        tmp_path, cache, binary=fake.argv, secrets=MemorySecrets(), config_file=own
    )
    await resolver.prepare(bp_track("1"))
    first = fake.runs()[-1]
    assert (first["config"]["username"], first["config"]["password"]) == ("file-user", "file pass")
    assert first["config"]["quality"] == "high" and first["config"]["key_system"] == "camelot"
    assert first["config"]["downloads_directory"] != "D:/Music/Beatport"
    assert first["nested"] == ["tag_mappings"]
    info = await cache.info("beatport:1")
    assert info is not None and info.ext == "m4a"
    assert own.read_bytes().startswith(b"\xef\xbb\xbfusername: file-user")  # never changed

    # The secrets win over the file's credentials, the quality setting over its quality.
    resolver = await start_resolver(
        tmp_path, cache, binary=fake.argv, config_file=own, quality="lossless"
    )
    await resolver.prepare(bp_track("2"))
    second = fake.runs()[-1]
    assert (second["config"]["username"], second["config"]["password"]) == (USERNAME, PASSWORD)
    assert second["config"]["quality"] == "lossless"


async def test_missing_credentials_never_run_beatportdl(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    for secrets in (MemorySecrets(), None, MemorySecrets({"username": USERNAME})):
        resolver = await start_resolver(tmp_path, cache, binary=fake.argv, secrets=secrets)
        with caplog.at_level(logging.WARNING):
            for _ in range(2):
                with pytest.raises(NotAcquirable, match="no Beatport credentials"):
                    await resolver.prepare(bp_track())
        assert caplog.text.count("no Beatport credentials") == 1  # logged once per resolver
        caplog.clear()
    assert fake.runs() == []


async def test_config_file_problems_are_not_acquirable(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    missing = tmp_path / "nope" / "beatportdl-config.yml"
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, config_file=missing)
    with pytest.raises(NotAcquirable, match="cannot be read"):
        await resolver.prepare(bp_track())
    without_credentials = tmp_path / "beatportdl-config.yml"
    without_credentials.write_text("quality: high\n", encoding="utf-8")
    resolver = await start_resolver(
        tmp_path, cache, binary=fake.argv, secrets=MemorySecrets(), config_file=without_credentials
    )
    with pytest.raises(NotAcquirable, match="no Beatport username or password"):
        await resolver.prepare(bp_track())


async def test_login_refused_is_not_acquirable(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("bad_login")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(NotAcquirable, match=r"^login failed \(HTTP 403\)"):
        await resolver.prepare(bp_track())
    assert leftovers(tmp_path, cache) == []
    assert not (tmp_path / "data" / "beatportdl-credentials.json").exists()


async def test_login_without_network_is_transient(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("login_offline")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(AcquisitionFailed, match=r"^cannot reach Beatport to log in"):
        await resolver.prepare(bp_track())


async def test_secrets_never_reach_messages_or_logs(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    fake.scenario("echo_password")
    resolver = await start_resolver(
        tmp_path, cache, binary=fake.argv, proxy="http://proxyuser:pr0xy-pass@127.0.0.1:3128"
    )
    with caplog.at_level(logging.DEBUG), pytest.raises(NotAcquirable) as caught:
        await resolver.prepare(bp_track())
    message = str(caught.value)
    assert "wrong password ***" in message and PASSWORD not in message
    assert PASSWORD not in caplog.text and "pr0xy-pass" not in caplog.text
    (run,) = fake.runs()
    assert run["config"]["proxy"] == "http://proxyuser:pr0xy-pass@127.0.0.1:3128"


# --------------------------------------------------------------------------------------
# Credentials: the Beatport provider's account
# --------------------------------------------------------------------------------------

ACCOUNT_VARIABLES = (
    "BEATPORT_USERNAME",
    "BEATPORT_PASSWORD",
)


@pytest.fixture
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SecretsStore:
    """The hub's secrets store (its file only), no Beatport account in the environment."""
    for name in ACCOUNT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return SecretsStore(tmp_path / "secrets", use_keyring=False)


def chain_view(store: SecretsStore) -> SecretsView:
    """The view the resolver chain gives beatportdl."""
    return store.view(BeatportDlResolver.secrets_namespace)


async def test_downloads_use_the_beatport_provider_s_account(
    cache: AudioCache,
    fake: FakeTool,
    tmp_path: Path,
    store: SecretsStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert BeatportDlResolver.secrets_namespace == "beatport"
    # Entered once, for the Beatport provider: downloads use the same account.
    await store.set("beatport.username", USERNAME)
    await store.set("beatport.password", PASSWORD)
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, secrets=chain_view(store))
    await resolver.prepare(bp_track("1"))

    # The old beatportdl.* names are not read any more.
    await store.set("beatportdl.username", "downloads@example.com")
    monkeypatch.setenv("BEATPORTDL_PASSWORD", "downloads password")
    await resolver.prepare(bp_track("2"))

    # The environment's account wins over the stored one, with no restart.
    monkeypatch.setenv("BEATPORT_USERNAME", "provider-env@example.com")
    monkeypatch.setenv("BEATPORT_PASSWORD", "provider env password")
    await resolver.prepare(bp_track("3"))

    accounts = [(run["config"]["username"], run["config"]["password"]) for run in fake.runs()]
    assert accounts == [
        (USERNAME, PASSWORD),
        (USERNAME, PASSWORD),
        ("provider-env@example.com", "provider env password"),
    ]
    for key in ("1", "2", "3"):
        assert await cache.info(f"beatport:{key}") is not None
    # The resolver reads the provider's secrets; it never writes them.
    stored = json.loads((tmp_path / "secrets" / SECRETS_FILE).read_text(encoding="utf-8"))
    assert stored == {
        "beatport.username": USERNAME,
        "beatport.password": PASSWORD,
        "beatportdl.username": "downloads@example.com",
    }


async def test_missing_credentials_point_at_the_shared_account(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, store: SecretsStore
) -> None:
    await store.set("beatport.username", USERNAME)  # half an account
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, secrets=chain_view(store))
    with pytest.raises(NotAcquirable, match=r"^no Beatport credentials: ") as caught:
        await resolver.prepare(bp_track())
    message = str(caught.value)
    for needle in (
        "set beatport.username and beatport.password",
        "hub secrets set beatport.username",
        "BEATPORT_USERNAME and BEATPORT_PASSWORD",
        "config_file",
    ):
        assert needle in message
    assert USERNAME not in message
    assert fake.runs() == []

    hint = classify(
        read_report(output_lines(b"load config: username or password is not provided\n")),
        quality="lossless",
        returncode=1,
    )
    assert "beatport.username and beatport.password" in str(hint)
    assert "beatportdl.*" not in str(hint) and "config_file" in str(hint)


def test_a_refused_login_names_the_credentials_it_tried() -> None:
    login = read_report(
        output_lines(b"Logging in\nbeatport: login: request failed with status code: 403\n")
    )
    from_secrets = str(classify(login, quality="lossless", returncode=1))
    assert from_secrets == (
        "login failed (HTTP 403); check the beatport.username and beatport.password secrets"
    )
    assert len(from_secrets) <= _NOTE_PART_CHARS  # all of it fits in the Wanted note
    from_file = classify(
        login, quality="lossless", returncode=1, login_hint=bpdl._CONFIG_LOGIN_HINT
    )
    assert str(from_file) == (
        "login failed (HTTP 403); check the username and password in config_file"
    )
    # The other ways a login is refused carry the hint too.
    for line in (
        f"{URL} fetch track: invalid token and authorization error: login: request failed"
        " with status code: 403",
        f"{URL} fetch track: request failed with status code: 401 - Authentication"
        " credentials were not provided.",
    ):
        report = read_report(output_lines(line.encode()))
        refused = classify(report, quality="lossless", returncode=1, login_hint="HINT")
        assert isinstance(refused, NotAcquirable) and str(refused).endswith("; HINT")


async def test_a_refused_login_says_where_its_credentials_came_from(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, store: SecretsStore
) -> None:
    own = tmp_path / "beatportdl-config.yml"
    own.write_text('username: file-user\npassword: "file pass"\n', encoding="utf-8")
    fake.scenario("bad_login")
    resolver = await start_resolver(
        tmp_path, cache, binary=fake.argv, secrets=chain_view(store), config_file=own
    )
    with pytest.raises(NotAcquirable) as from_file:
        await resolver.prepare(bp_track("1"))
    # The Beatport provider's account, once set, wins over config_file's.
    await store.set("beatport.username", USERNAME)
    await store.set("beatport.password", PASSWORD)
    with pytest.raises(NotAcquirable) as from_secrets:
        await resolver.prepare(bp_track("2"))

    assert str(from_file.value) == (
        "login failed (HTTP 403); check the username and password in config_file"
    )
    assert str(from_secrets.value) == (
        "login failed (HTTP 403); check the beatport.username and beatport.password secrets"
    )
    used = [(run["config"]["username"], run["config"]["password"]) for run in fake.runs()]
    assert used == [("file-user", "file pass"), (USERNAME, PASSWORD)]


@pytest.mark.parametrize(
    ("scenario", "error", "pattern"),
    [
        ("not_found", NotAcquirable, r"^not found on Beatport \(HTTP 404"),
        ("territory", NotAcquirable, r"^not available in your territory"),
        ("no_permission", NotAcquirable, r"^your Beatport plan does not allow this download"),
        ("quality_unavailable", NotAcquirable, r'^quality "high" is not available.*"medium"'),
        ("relogin_refused", NotAcquirable, r"^login failed \(HTTP 403\)"),
        ("offline", AcquisitionFailed, r"^network error during fetch track"),
        ("cut_short", AcquisitionFailed, r"^network error during handle track"),
        ("server_error", AcquisitionFailed, r"^Beatport server error during fetch track release"),
        ("no_file", NotAcquirable, r"it read another beatportdl-config\.yml"),
        (
            "unsupported",
            NotAcquirable,
            r"^beatportdl produced a \.opus file, which Engine cannot play",
        ),
        ("crash", AcquisitionFailed, r"^beatportdl crashed: panic: runtime error"),
        ("corrupt", AcquisitionFailed, r"^beatportdl's m4a file does not parse as audio"),
    ],
)
async def test_failures_are_mapped(
    cache: AudioCache,
    fake: FakeTool,
    tmp_path: Path,
    scenario: str,
    error: type[AcquisitionError],
    pattern: str,
) -> None:
    fake.scenario(scenario)
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(error) as caught:
        await resolver.prepare(bp_track())
    assert type(caught.value) is error and re.search(pattern, str(caught.value)), caught.value
    assert await cache.info(f"beatport:{TRACK_ID}") is None
    assert leftovers(tmp_path, cache) == []


async def test_a_rate_limit_carries_its_retry_after(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("throttled")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(AcquisitionFailed) as caught:
        await resolver.prepare(bp_track())
    assert caught.value.retry_after == 120.0


async def test_medium_hls_needs_ffmpeg(cache: AudioCache, fake: FakeTool, tmp_path: Path) -> None:
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, quality="medium-hls")
    with pytest.raises(NotAcquirable, match="needs ffmpeg"):
        await resolver.prepare(bp_track())
    fake.monkeypatch.setenv("FAKE_BPDL_FFMPEG", "1")
    await resolver.prepare(bp_track())
    assert (await cache.info(f"beatport:{TRACK_ID}")) is not None


async def test_a_tagging_error_after_the_download_keeps_the_file(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    fake.scenario("tag_error")
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with caplog.at_level(logging.INFO):
        await resolver.prepare(bp_track())
    assert await cache.info(f"beatport:{TRACK_ID}") is not None
    assert "tag track: taglib: file save failed (the file is kept)" in caplog.text


HANG_S = 3.0  # how long the "hang" scenario sleeps before it marks that it survived


async def no_survivor(fake: FakeTool) -> bool:
    """Wait until a "hang" run that was not killed would have written its last mark."""
    started_at = (fake.marks / "started").stat().st_mtime
    await asyncio.sleep(max(0.0, started_at + HANG_S + 0.5 - time.time()))
    return not (fake.marks / "survived").exists()


async def test_a_hanging_beatportdl_is_killed(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("hang", sleep=HANG_S)
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, timeout_s=2.0)
    began = time.monotonic()
    with pytest.raises(AcquisitionFailed, match=r"^timeout: beatportdl did not finish within 2 s"):
        await resolver.prepare(bp_track())
    assert time.monotonic() - began < 2.0 + 12  # killed, not waited out
    assert (fake.marks / "started").exists()  # it had begun writing a file

    assert await no_survivor(fake)
    assert await cache.info(f"beatport:{TRACK_ID}") is None  # the partial file never counts
    assert leftovers(tmp_path, cache) == []


async def test_stopping_the_resolver_kills_a_running_download(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("hang", sleep=HANG_S)
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    task = asyncio.create_task(resolver.prepare(bp_track()))
    await wait_for_file(fake.marks / "started")

    await resolver.stop()
    with pytest.raises(AcquisitionFailed, match="cancelled"):
        await task

    assert await no_survivor(fake)
    assert leftovers(tmp_path, cache) == []


async def test_one_download_per_track_at_a_time(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    fake.scenario("slow", sleep=0.5)
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv, max_parallel=2)
    t = bp_track()
    await asyncio.gather(resolver.prepare(t), resolver.prepare(t), resolver.prepare(t))
    assert len(fake.runs()) == 1
    assert await cache.info(t.ref) is not None


async def test_unusable_tracks_and_setups(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    resolver = await start_resolver(tmp_path, cache, binary=fake.argv)
    with pytest.raises(NotAcquirable, match="is not a Beatport track"):
        await resolver.prepare(Track(provider="spotify", key="s", title="x"))
    with pytest.raises(NotAcquirable, match="no length to match"):
        await resolver.prepare(Track(provider="youtube", key="dQw4w9WgXcQ", title="x"))
    with pytest.raises(NotAcquirable, match="not a Beatport track id"):
        await resolver.prepare(bp_track(key="not-a-number"))

    without_cache = await start_resolver(tmp_path, None, binary=fake.argv)
    with pytest.raises(NotAcquirable, match="no audio cache"):
        await without_cache.prepare(bp_track())

    with caplog.at_level(logging.WARNING):
        missing = await start_resolver(tmp_path, cache, binary=str(tmp_path / "no-beatportdl"))
        for _ in range(2):
            with pytest.raises(NotAcquirable, match="was not found"):
                await missing.prepare(bp_track())
    assert caplog.text.count("was not found") == 1  # a config problem is logged once
    assert fake.runs() == []


async def test_leftover_job_directories_are_removed_at_start(
    cache: AudioCache, fake: FakeTool, tmp_path: Path
) -> None:
    jobs = tmp_path / "data" / "jobs"
    stale = jobs / "job-17000001-abc123"
    stale.mkdir(parents=True)
    (stale / "beatportdl-config.yml").write_text('password: "secret"\n', encoding="utf-8")
    other = jobs / "not-ours"
    other.mkdir()
    await start_resolver(tmp_path, cache, binary=fake.argv)
    assert not stale.exists() and other.exists()


# --------------------------------------------------------------------------------------
# In the resolver chain, loaded from its entry point
# --------------------------------------------------------------------------------------


async def test_the_chain_prepares_beatport_tracks_with_beatportdl(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The secrets store's naming: beatport.username -> BEATPORT_USERNAME.
    monkeypatch.setenv("BEATPORT_USERNAME", USERNAME)
    monkeypatch.setenv("BEATPORT_PASSWORD", PASSWORD)
    config = HubConfig.model_validate(
        {
            "resolve": {"order": ["cache", "beatportdl"], "max_attempts": 1},
            "resolvers": {"beatportdl": {"binary": fake.argv}},
        }
    )
    outcomes: list[PrepareOutcome] = []
    chain = ResolverChain(
        config=config,
        clock=FakeClock(),
        log=logging.getLogger("test.beatportdl.chain"),
        runner=thread_runner,
        data_dir=tmp_path / "data",
        background=BackgroundTasks(logging.getLogger("test.beatportdl.bg")),
        index_for=lambda provider: None,
        prepare_workers=1,
        audio_cache=cache,
        secrets=SecretsStore(tmp_path / "data", use_keyring=False),
        on_outcome=lambda track, outcome: outcomes.append(outcome),
    )
    await chain.start()
    try:
        assert chain.ids() == ["cache", "beatportdl"]
        good, refused = bp_track("1"), bp_track("2")
        assert chain.enqueue_prepare(good)
        await chain.drain(timeout=60)
        fake.scenario("bad_login")  # and no token any more, so beatportdl logs in again
        (tmp_path / "data" / "resolvers" / "beatportdl" / "beatportdl-credentials.json").unlink()
        assert chain.enqueue_prepare(refused)
        await chain.drain(timeout=60)

        hit = await chain.resolve(good, budget_s=5.0)
        assert hit is not None and hit[0] == "cache" and hit[1].ext == "m4a"
        assert [(o.track_ref, o.status, o.resolver) for o in outcomes] == [
            ("beatport:1", "resolved", "beatportdl"),
            ("beatport:2", "not_acquirable", "beatportdl"),
        ]
        assert outcomes[1].note is not None
        assert outcomes[1].note.startswith("beatportdl: login failed (HTTP 403)")
    finally:
        await chain.stop()


async def test_the_chain_downloads_with_the_beatport_provider_s_account(
    cache: AudioCache, fake: FakeTool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As in a Docker setup: only the Beatport provider's variables are set.
    monkeypatch.setenv("BEATPORT_USERNAME", USERNAME)
    monkeypatch.setenv("BEATPORT_PASSWORD", PASSWORD)
    config = HubConfig.model_validate(
        {
            "resolve": {"order": ["cache", "beatportdl"], "max_attempts": 1},
            "resolvers": {"beatportdl": {"binary": fake.argv}},
        }
    )
    outcomes: list[PrepareOutcome] = []
    chain = ResolverChain(
        config=config,
        clock=FakeClock(),
        log=logging.getLogger("test.beatportdl.chain"),
        runner=thread_runner,
        data_dir=tmp_path / "data",
        background=BackgroundTasks(logging.getLogger("test.beatportdl.bg")),
        index_for=lambda provider: None,
        prepare_workers=1,
        audio_cache=cache,
        secrets=SecretsStore(tmp_path / "data", use_keyring=False),
        on_outcome=lambda track, outcome: outcomes.append(outcome),
    )
    await chain.start()
    try:
        assert chain.enqueue_prepare(bp_track("1"))
        await chain.drain(timeout=60)
    finally:
        await chain.stop()
    assert [(o.track_ref, o.status, o.resolver) for o in outcomes] == [
        ("beatport:1", "resolved", "beatportdl")
    ]
    (run,) = fake.runs()
    assert (run["config"]["username"], run["config"]["password"]) == (USERNAME, PASSWORD)
