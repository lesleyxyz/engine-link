"""The run file: how ``hub get`` finds the running hub.

``hub run`` writes ``<data_dir>/hub.run.json`` once its bridge listens, and removes it when
it stops (only while the file is still its own):

    {"pid": 1234, "url": "http://127.0.0.1:49731", "token": "...", "version": "...",
     "started_at": 1761400000.0}

``url`` is the bridge, ``token`` its admin token (the bridge's ``/admin/`` endpoints take
nothing else, and the edge's token is not valid there). The file is created readable by
its owner only (mode 0600 where modes exist; on Windows the data directory's own access
rules apply) and replaced atomically. A run file left behind by a hub that crashed is
recognized by its bridge not answering.
"""

from __future__ import annotations

import contextlib
import json
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from hub import __version__

RUN_FILE = "hub.run.json"


@dataclass(frozen=True)
class RunInfo:
    pid: int
    url: str
    token: str
    version: str
    started_at: float


def run_file_path(data_dir: Path) -> Path:
    return Path(data_dir) / RUN_FILE


def write_run_file(data_dir: Path, *, url: str, token: str) -> Path:
    """Write the run file atomically; returns its path."""
    path = run_file_path(data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "pid": os.getpid(),
        "url": url,
        "token": token,
        "version": __version__,
        "started_at": time.time(),
    }
    # mkstemp creates the file with mode 0600 on POSIX: never readable by others.
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            json.dump(data, fh)
            fh.write("\n")
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    return path


def read_run_file(data_dir: Path) -> RunInfo | None:
    """The run file's contents; None when there is none or it is unreadable."""
    try:
        data = json.loads(run_file_path(data_dir).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    pid, url, token = data.get("pid"), data.get("url"), data.get("token")
    if not (isinstance(pid, int) and isinstance(url, str) and isinstance(token, str)):
        return None
    if not url.startswith("http://127.0.0.1:") and not url.startswith("http://[::1]:"):
        return None  # the admin endpoints are loopback only
    version = data.get("version")
    started = data.get("started_at")
    return RunInfo(
        pid=pid,
        url=url,
        token=token,
        version=version if isinstance(version, str) else "",
        started_at=float(started) if isinstance(started, int | float) else 0.0,
    )


def remove_run_file(data_dir: Path, token: str) -> None:
    """Remove the run file if it is still the one written with ``token``."""
    info = read_run_file(data_dir)
    if info is None or info.token != token:
        return
    with contextlib.suppress(OSError):
        run_file_path(data_dir).unlink()
