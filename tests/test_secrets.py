from __future__ import annotations

import asyncio
import json
import logging
import os
import stat
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, ClassVar

import keyring
import keyring.core
import pytest
from keyring.backend import KeyringBackend
from keyring.backends import chainer, fail, null
from keyring.errors import KeyringError, PasswordDeleteError

import hub.storage.secrets as secrets_module
from hub.providers.base import SecretsView
from hub.storage.secrets import KEYRING_SERVICE, SECRETS_FILE, SecretsStore, env_var_name

LOGGER = "hub.storage.secrets"


class MemoryKeyring(KeyringBackend):
    """In-memory keyring. Its priority is below the fail backend's, so keyring's own
    detection never picks it: tests install it with ``keyring.set_keyring``."""

    priority = -100.0

    def __init__(self) -> None:
        super().__init__()
        self.store: dict[tuple[str, str], str] = {}
        self.calls: list[str] = []

    def get_password(self, service: str, username: str) -> str | None:
        self.calls.append("get")
        return self.store.get((service, username))

    def set_password(self, service: str, username: str, password: str) -> None:
        self.calls.append("set")
        self.store[(service, username)] = password

    def delete_password(self, service: str, username: str) -> None:
        self.calls.append("delete")
        try:
            del self.store[(service, username)]
        except KeyError:
            raise PasswordDeleteError("not found") from None


class BrokenKeyring(MemoryKeyring):
    """Every call fails, and the error text quotes the name, like some backends do."""

    def get_password(self, service: str, username: str) -> str | None:
        self.calls.append("get")
        raise KeyringError(f"locked: {username}")

    def set_password(self, service: str, username: str, password: str) -> None:
        self.calls.append("set")
        raise KeyringError(f"locked: {username}")

    def delete_password(self, service: str, username: str) -> None:
        self.calls.append("delete")
        raise KeyringError(f"locked: {username}")


class WriteFailsKeyring(MemoryKeyring):
    """Reads and deletes work, writes fail (e.g. a value too large for the Windows vault)."""

    def set_password(self, service: str, username: str, password: str) -> None:
        self.calls.append("set")
        raise OSError("value too large")


class HangingKeyring(MemoryKeyring):
    """Reads block, like an unlock prompt nobody answers."""

    def __init__(self) -> None:
        super().__init__()
        self.release = threading.Event()

    def get_password(self, service: str, username: str) -> str | None:
        self.calls.append("get")
        self.release.wait(5)  # bounded: never keep the test process alive
        return None


class EmptyChainer(chainer.ChainerBackend):
    """A chainer with nothing to chain (what keyring picks when no backend is viable)."""

    backends: ClassVar[list[Any]] = []


Installer = Callable[[KeyringBackend], Any]


@pytest.fixture(autouse=True)
def install_keyring(monkeypatch: pytest.MonkeyPatch) -> Iterator[Installer]:
    """Never touch the real OS keyring: every test starts with keyring's fail backend, and
    the process-wide backend (even "not detected yet") is restored afterwards."""
    monkeypatch.setattr(keyring.core, "_keyring_backend", keyring.core._keyring_backend)
    keyring.set_keyring(fail.Keyring())

    def install(backend: KeyringBackend) -> Any:
        keyring.set_keyring(backend)
        return backend

    yield install


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("HUBTEST"):
            monkeypatch.delenv(name)


def write_file(data_dir: Path, content: str | bytes) -> Path:
    path = data_dir / SECRETS_FILE
    if isinstance(content, str):
        path.write_text(content, encoding="utf-8")
    else:
        path.write_bytes(content)
    return path


def read_file(data_dir: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((data_dir / SECRETS_FILE).read_text(encoding="utf-8"))
    return data


def listing(data_dir: Path) -> list[str]:
    return sorted(p.name for p in data_dir.iterdir())


def corrupt_backups(data_dir: Path) -> list[Path]:
    return list(data_dir.glob(f"{SECRETS_FILE}.corrupt-*"))


# -- names and environment ----------------------------------------------------------------


def test_env_var_name() -> None:
    assert env_var_name("beatport.username") == "BEATPORT_USERNAME"
    assert env_var_name("my-prov.api-key") == "MY_PROV_API_KEY"
    assert env_var_name("youtube.dataapi.key") == "YOUTUBE_DATAAPI_KEY"


async def test_env_wins_then_keyring_then_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, install_keyring: Installer
) -> None:
    kr = install_keyring(MemoryKeyring())
    kr.store[(KEYRING_SERVICE, "hubtest.token")] = "from-keyring"
    write_file(tmp_path, json.dumps({"hubtest.token": "from-file"}))
    store = SecretsStore(tmp_path)

    monkeypatch.setenv("HUBTEST_TOKEN", "from-env")
    assert await store.get("hubtest.token") == "from-env"
    monkeypatch.setenv("HUBTEST_TOKEN", "")  # declared but empty: unset
    assert await store.get("hubtest.token") == "from-keyring"
    monkeypatch.delenv("HUBTEST_TOKEN")
    kr.store.clear()
    assert await store.get("hubtest.token") == "from-file"


async def test_env_is_read_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HUBTEST_API_KEY", "from-env")
    store = SecretsStore(tmp_path, use_keyring=False)
    await store.set("hubtest.api-key", "stored")
    assert os.environ["HUBTEST_API_KEY"] == "from-env"
    assert await store.get("hubtest.api-key") == "from-env"  # dashes map to underscores
    await store.delete("hubtest.api-key")
    assert os.environ["HUBTEST_API_KEY"] == "from-env"
    monkeypatch.delenv("HUBTEST_API_KEY")
    assert await store.get("hubtest.api-key") is None


# -- the file -----------------------------------------------------------------------------


async def test_file_round_trip(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path / "data", use_keyring=False)
    assert await store.get("hubtest.user") is None
    await store.set("hubtest.user", "dj")
    await store.set("hubtest.token", '{"access_token": "abc", "expires_in": 3600}')
    await store.set("hubtest.unicode", "pässwörd ✓")
    assert await store.get("hubtest.user") == "dj"

    reopened = SecretsStore(tmp_path / "data", use_keyring=False)
    assert await reopened.get("hubtest.token") == '{"access_token": "abc", "expires_in": 3600}'
    assert await reopened.get("hubtest.unicode") == "pässwörd ✓"
    assert set(read_file(tmp_path / "data")) == {"hubtest.user", "hubtest.token", "hubtest.unicode"}

    await reopened.delete("hubtest.user")
    await reopened.delete("hubtest.never-stored")  # missing is fine
    assert await store.get("hubtest.user") is None
    assert "hubtest.user" not in read_file(tmp_path / "data")
    assert store.keyring_in_use is False


async def test_lone_surrogates_round_trip_through_the_file(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    await store.set("hubtest.odd", "a\ud800b")
    assert await SecretsStore(tmp_path, use_keyring=False).get("hubtest.odd") == "a\ud800b"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
async def test_file_mode_is_0600(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, use_keyring=False)
    await store.set("hubtest.a", "1")
    assert stat.S_IMODE((tmp_path / SECRETS_FILE).stat().st_mode) == 0o600
    assert await store.get("hubtest.a") == "1"
    assert not caplog.records  # our own file is private: no warning
    # A rewrite of a file someone made world-readable tightens it again.
    os.chmod(tmp_path / SECRETS_FILE, 0o644)
    await store.set("hubtest.b", "2")
    assert stat.S_IMODE((tmp_path / SECRETS_FILE).stat().st_mode) == 0o600


async def test_world_readable_file_is_warned_about_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    path = write_file(tmp_path, json.dumps({"hubtest.a": "1"}))
    if sys.platform == "win32":
        # Windows reports 0o666 for any writable file; run the POSIX branch anyway.
        monkeypatch.setattr(secrets_module, "_POSIX", True)
    else:
        os.chmod(path, 0o644)
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, use_keyring=False)
    assert await store.get("hubtest.a") == "1"
    assert await store.get("hubtest.a") == "1"
    assert len([r for r in caplog.records if "chmod 600" in r.getMessage()]) == 1
    await store.set("hubtest.b", "2")  # the chmod branch of the atomic write
    assert read_file(tmp_path) == {"hubtest.a": "1", "hubtest.b": "2"}


async def test_writes_are_atomic_and_leave_no_temp_files(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    for i in range(5):
        await store.set(f"hubtest.k{i}", str(i))
    assert listing(tmp_path) == [SECRETS_FILE]
    assert read_file(tmp_path) == {f"hubtest.k{i}": str(i) for i in range(5)}


async def test_concurrent_writes_all_persist(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    await asyncio.gather(*(store.set(f"hubtest.k{i}", f"v{i}") for i in range(25)))
    await asyncio.gather(*(store.get(f"hubtest.k{i}") for i in range(25)))
    assert read_file(tmp_path) == {f"hubtest.k{i}": f"v{i}" for i in range(25)}


async def test_external_edits_are_seen(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    assert await store.get("hubtest.pasted") is None
    write_file(tmp_path, json.dumps({"hubtest.pasted": "token-from-the-docs-page"}))
    assert await store.get("hubtest.pasted") == "token-from-the-docs-page"


async def test_bom_written_by_notepad_is_fine(tmp_path: Path) -> None:
    write_file(tmp_path, b"\xef\xbb\xbf" + json.dumps({"hubtest.a": "1"}).encode())
    assert await SecretsStore(tmp_path, use_keyring=False).get("hubtest.a") == "1"


@pytest.mark.parametrize("content", ["{not json", "[1, 2]", "null", b"\xff\xfe\x00garbage", ""])
async def test_corrupt_file_reads_as_empty_and_is_kept_aside(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, content: str | bytes
) -> None:
    write_file(tmp_path, content)
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, use_keyring=False)
    assert await store.get("hubtest.a") is None
    assert await store.get("hubtest.a") is None
    warnings = [r for r in caplog.records if "corrupt" in r.getMessage()]
    assert len(warnings) == 1  # once per file version, not once per read

    await store.delete("hubtest.a")  # nothing to delete: the corrupt file stays untouched
    assert (tmp_path / SECRETS_FILE).exists()
    assert not corrupt_backups(tmp_path)

    await store.set("hubtest.a", "fresh")
    backups = corrupt_backups(tmp_path)
    assert len(backups) == 1
    original = content.encode() if isinstance(content, str) else content
    assert backups[0].read_bytes() == original
    assert read_file(tmp_path) == {"hubtest.a": "fresh"}
    assert await store.get("hubtest.a") == "fresh"


async def test_non_string_values_are_ignored_but_preserved(tmp_path: Path) -> None:
    write_file(tmp_path, json.dumps({"hubtest.pin": 1234, "hubtest.ok": "yes", "x": None}))
    store = SecretsStore(tmp_path, use_keyring=False)
    assert await store.get("hubtest.pin") is None
    assert await store.get("hubtest.ok") == "yes"
    await store.set("hubtest.new", "v")
    assert read_file(tmp_path) == {
        "hubtest.pin": 1234,
        "hubtest.ok": "yes",
        "x": None,
        "hubtest.new": "v",
    }


async def test_unreadable_file_is_never_replaced(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    (tmp_path / SECRETS_FILE).mkdir()  # reading it fails on every OS
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, use_keyring=False)
    assert await store.get("hubtest.a") is None
    assert any("cannot read" in r.getMessage() for r in caplog.records)
    with pytest.raises(OSError):
        await store.set("hubtest.a", "v")
    assert (tmp_path / SECRETS_FILE).is_dir()


async def test_set_raises_when_nothing_can_store_it(tmp_path: Path) -> None:
    not_a_dir = tmp_path / "file"
    not_a_dir.write_text("x")
    store = SecretsStore(not_a_dir, use_keyring=False)
    assert await store.get("hubtest.a") is None
    with pytest.raises(OSError):
        await store.set("hubtest.a", "v")


# -- the keyring --------------------------------------------------------------------------


async def test_keyring_round_trip(tmp_path: Path, install_keyring: Installer) -> None:
    kr = install_keyring(MemoryKeyring())
    store = SecretsStore(tmp_path)
    await store.set("hubtest.token", "s3cret")
    assert kr.store == {(KEYRING_SERVICE, "hubtest.token"): "s3cret"}
    assert not (tmp_path / SECRETS_FILE).exists()
    assert await store.get("hubtest.token") == "s3cret"
    assert store.keyring_in_use is True
    await store.delete("hubtest.token")
    assert kr.store == {}
    assert await store.get("hubtest.token") is None
    await store.delete("hubtest.token")  # already gone: PasswordDeleteError is swallowed


async def test_keyring_set_drops_the_older_file_copy(
    tmp_path: Path, install_keyring: Installer
) -> None:
    kr = install_keyring(MemoryKeyring())
    write_file(tmp_path, json.dumps({"hubtest.token": "old", "hubtest.other": "keep"}))
    store = SecretsStore(tmp_path)
    await store.set("hubtest.token", "new")
    assert kr.store[(KEYRING_SERVICE, "hubtest.token")] == "new"
    assert read_file(tmp_path) == {"hubtest.other": "keep"}
    assert await store.get("hubtest.token") == "new"


async def test_delete_removes_from_keyring_and_file(
    tmp_path: Path, install_keyring: Installer
) -> None:
    kr = install_keyring(MemoryKeyring())
    kr.store[(KEYRING_SERVICE, "hubtest.token")] = "in-keyring"
    write_file(tmp_path, json.dumps({"hubtest.token": "in-file", "hubtest.other": "keep"}))
    store = SecretsStore(tmp_path)
    await store.delete("hubtest.token")
    assert kr.store == {}
    assert read_file(tmp_path) == {"hubtest.other": "keep"}
    assert await store.get("hubtest.token") is None


async def test_use_keyring_false_never_touches_the_keyring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, install_keyring: Installer
) -> None:
    kr = install_keyring(MemoryKeyring())

    def forbidden() -> None:
        raise AssertionError("keyring detection must not run")

    monkeypatch.setattr(keyring, "get_keyring", forbidden)
    store = SecretsStore(tmp_path, use_keyring=False)
    await store.set("hubtest.a", "1")
    assert await store.get("hubtest.a") == "1"
    await store.delete("hubtest.a")
    assert kr.calls == []


@pytest.mark.parametrize(
    "backend",
    [fail.Keyring, null.Keyring, EmptyChainer],
    ids=["fail", "null", "empty-chainer"],
)
async def test_unusable_backends_fall_back_to_the_file(
    tmp_path: Path, install_keyring: Installer, backend: type[KeyringBackend]
) -> None:
    install_keyring(backend())
    store = SecretsStore(tmp_path)
    await store.set("hubtest.a", "1")
    assert read_file(tmp_path) == {"hubtest.a": "1"}
    assert await store.get("hubtest.a") == "1"
    assert store.keyring_in_use is False


async def test_detection_runs_once_lazily_in_a_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    kr = MemoryKeyring()
    threads: list[str] = []

    def get_keyring() -> KeyringBackend:
        threads.append(threading.current_thread().name)
        return kr

    monkeypatch.setattr(keyring, "get_keyring", get_keyring)
    store = SecretsStore(tmp_path)
    assert threads == []  # lazily: not at construction
    assert store.keyring_in_use is None
    await asyncio.gather(*(store.get(f"hubtest.k{i}") for i in range(5)))
    await store.set("hubtest.k0", "v")
    assert len(threads) == 1
    assert threads[0] != threading.current_thread().name
    assert kr.store == {(KEYRING_SERVICE, "hubtest.k0"): "v"}


async def test_detection_that_hangs_falls_back_to_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    release = threading.Event()

    def get_keyring() -> KeyringBackend:
        release.wait(5)
        return MemoryKeyring()

    monkeypatch.setattr(keyring, "get_keyring", get_keyring)
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, keyring_timeout_s=0.05)
    try:
        await store.set("hubtest.a", "1")
    finally:
        release.set()
    assert read_file(tmp_path) == {"hubtest.a": "1"}
    assert store.keyring_in_use is False
    assert any("detection failed" in r.getMessage() for r in caplog.records)


async def test_detection_errors_fall_back_to_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def get_keyring() -> KeyringBackend:
        raise RuntimeError("no D-Bus session")

    monkeypatch.setattr(keyring, "get_keyring", get_keyring)
    store = SecretsStore(tmp_path)
    await store.set("hubtest.a", "1")
    assert await store.get("hubtest.a") == "1"
    assert read_file(tmp_path) == {"hubtest.a": "1"}


async def test_keyring_errors_fall_back_to_the_file(
    tmp_path: Path, install_keyring: Installer, caplog: pytest.LogCaptureFixture
) -> None:
    kr = install_keyring(BrokenKeyring())
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path)
    await store.set("hubtest.a", "1")
    assert read_file(tmp_path) == {"hubtest.a": "1"}
    assert await store.get("hubtest.a") == "1"
    await store.delete("hubtest.a")
    assert await store.get("hubtest.a") is None
    assert {"get", "set", "delete"} <= set(kr.calls)
    assert any("falling back" in r.getMessage() for r in caplog.records)
    # Still usable: a broken call is not a hung keyring.
    assert store.keyring_in_use is True


async def test_failed_keyring_write_removes_the_stale_keyring_value(
    tmp_path: Path, install_keyring: Installer
) -> None:
    kr = install_keyring(WriteFailsKeyring())
    kr.store[(KEYRING_SERVICE, "hubtest.token")] = "old"
    store = SecretsStore(tmp_path)
    await store.set("hubtest.token", "new")
    assert kr.store == {}  # the old value would otherwise shadow the file copy
    assert read_file(tmp_path) == {"hubtest.token": "new"}
    assert await store.get("hubtest.token") == "new"


async def test_hanging_keyring_is_dropped_after_a_timeout(
    tmp_path: Path, install_keyring: Installer, caplog: pytest.LogCaptureFixture
) -> None:
    kr = install_keyring(HangingKeyring())
    write_file(tmp_path, json.dumps({"hubtest.a": "from-file"}))
    caplog.set_level(logging.WARNING, logger=LOGGER)
    store = SecretsStore(tmp_path, keyring_timeout_s=0.05)
    try:
        t0 = time.perf_counter()
        assert await store.get("hubtest.a") == "from-file"
        assert time.perf_counter() - t0 < 2.0
        assert store.keyring_in_use is False
        assert await store.get("hubtest.a") == "from-file"
        await store.set("hubtest.b", "2")
        assert kr.calls == ["get"]  # never asked again
        assert read_file(tmp_path) == {"hubtest.a": "from-file", "hubtest.b": "2"}
        assert len([r for r in caplog.records if "did not answer" in r.getMessage()]) == 1
    finally:
        kr.release.set()


# -- views, validation, logging -----------------------------------------------------------


async def test_view_prefixes_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    view: SecretsView = store.view("hubtest")
    monkeypatch.setenv("HUBTEST_USERNAME", "dj-env")
    assert await view.get("username") == "dj-env"
    await view.set("refresh-token", "r1")
    assert await store.get("hubtest.refresh-token") == "r1"
    assert read_file(tmp_path) == {"hubtest.refresh-token": "r1"}
    await view.delete("refresh-token")
    assert await store.get("hubtest.refresh-token") is None
    assert await store.view("other").get("username") is None


# -- views ---------------------------------------------------------------------------------


async def test_a_view_reads_only_its_own_namespace(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    await store.set("hubtest.username", "shared-user")
    view = store.view("hubtest-dl")
    assert repr(view) == "SecretsView('hubtest-dl')"
    assert await view.get("username") is None
    assert await store.view("hubtest").get("username") == "shared-user"


async def test_invalid_names_and_values_are_rejected(tmp_path: Path) -> None:
    store = SecretsStore(tmp_path, use_keyring=False)
    for bad in ("", "a\x00b"):
        with pytest.raises(ValueError):
            await store.get(bad)
        with pytest.raises(ValueError):
            await store.set(bad, "v")
        with pytest.raises(ValueError):
            await store.delete(bad)
    with pytest.raises(ValueError):
        store.view("")
    with pytest.raises(ValueError):
        await store.view("hubtest").get("")
    with pytest.raises(TypeError):
        await store.set("hubtest.a", 5)  # type: ignore[arg-type]
    assert not (tmp_path / SECRETS_FILE).exists()


async def test_names_and_values_are_never_logged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    install_keyring: Installer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=LOGGER)
    name = "hubtest.top-secret-name"
    value = "s3cr3t-VALUE-9f8e7d"
    needles = ["top-secret-name", "TOP_SECRET_NAME", "s3cr3t-VALUE"]

    # The file path, a corrupt file, an unusable keyring.
    write_file(tmp_path, "{corrupt")
    store = SecretsStore(tmp_path)
    await store.get(name)
    await store.set(name, value)
    monkeypatch.setenv("HUBTEST_TOP_SECRET_NAME", value)
    await store.set(name, value)
    await store.get(name)
    monkeypatch.delenv("HUBTEST_TOP_SECRET_NAME")
    await store.delete(name)

    # A keyring whose errors quote the name, then one that hangs.
    install_keyring(BrokenKeyring())
    broken = SecretsStore(tmp_path / "b")
    await broken.set(name, value)
    await broken.get(name)
    await broken.delete(name)
    hanging = install_keyring(HangingKeyring())
    try:
        slow = SecretsStore(tmp_path / "h", keyring_timeout_s=0.05)
        await slow.set(name, value)
        await slow.get(name)
    finally:
        hanging.release.set()
    await store.view("hubtest").get("top-secret-name")

    assert len(caplog.records) >= 5
    for record in caplog.records:
        text = f"{record.getMessage()} {record.exc_text or ''} {record.stack_info or ''}"
        for needle in needles:
            assert needle not in text, record.getMessage()
