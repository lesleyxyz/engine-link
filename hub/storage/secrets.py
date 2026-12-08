"""Secrets live outside the config file.

Lookup order for ``get("<namespace>.<name>")``: the environment variable
``<NAMESPACE>_<NAME>`` (upper case, dots and dashes become underscores, e.g.
``BEATPORT_USERNAME``), then the OS keyring (service ``engine-link-hub``) when a usable
backend exists, then ``<data_dir>/secrets.json`` (created with mode 0600 where the OS
supports it). ``set`` writes to the keyring when usable, else to the file. Keyring calls
are blocking, so they run in a thread. Values are never logged.

Details:

- Environment variables are read-only, and an empty one counts as unset (Docker and
  compose files often declare variables they leave empty).
- The keyring is usable unless ``keyring.get_keyring()`` is the fail or null backend, or a
  chainer with nothing to chain. That is detected once, lazily, in a thread. Any keyring
  error falls back to the file; a keyring that does not answer within
  ``keyring_timeout_s`` (an unlock prompt nobody answers) is dropped for the rest of the
  process, so stuck calls do not pile up threads.
- ``set`` keeps one stored copy: after a keyring write the file copy is removed, and when a
  keyring write fails the older keyring value is removed so it cannot shadow the file.
- ``delete`` removes the secret from both the keyring and the file; missing is fine.
- ``view(namespace)`` hands one provider or resolver its own names: the view's
  ``get(name)`` reads ``"<namespace>.<name>"`` from every source.
- The file is a flat JSON object ``{"<namespace>.<name>": "<value>"}``, written atomically
  (temporary file, fsync, ``os.replace``). A corrupt file reads as empty with a warning;
  the next ``set`` moves it aside to ``secrets.json.corrupt-<ns>`` instead of losing it.
- Log lines never carry secret names or values, only the file path and error types.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from hub.providers.base import SecretsView

KEYRING_SERVICE = "engine-link-hub"
SECRETS_FILE = "secrets.json"

_POSIX = os.name == "posix"  # file modes mean something (Windows only has a read-only bit)

log = logging.getLogger(__name__)


def env_var_name(name: str) -> str:
    """``"beatport.username"`` -> ``"BEATPORT_USERNAME"``; ``"a-b.c"`` -> ``"A_B_C"``."""
    return name.upper().replace(".", "_").replace("-", "_")


def _check_name(name: object) -> None:
    # The message never repeats the name: exception texts end up in logs.
    if not isinstance(name, str) or not name or "\x00" in name:
        raise ValueError("a secret name must be a non-empty string without NUL characters")


class SecretsStore:
    def __init__(
        self, data_dir: Path, *, use_keyring: bool = True, keyring_timeout_s: float = 5.0
    ) -> None:
        self.path = Path(data_dir) / SECRETS_FILE
        self.use_keyring = use_keyring
        self.keyring_timeout_s = keyring_timeout_s
        self._backend: Any = None  # the usable keyring backend, once detected
        self._detected = not use_keyring
        self._detect_lock = asyncio.Lock()
        self._file_lock = asyncio.Lock()
        self._warned: set[object] = set()

    @property
    def keyring_in_use(self) -> bool | None:
        """True or False once detection ran, None before (for health output)."""
        return (self._backend is not None) if self._detected else None

    async def get(self, name: str) -> str | None:
        _check_name(name)
        value = os.environ.get(env_var_name(name))
        if value:
            return value
        backend = await self._keyring()
        if backend is not None:
            try:
                stored = await self._keyring_call(backend.get_password, KEYRING_SERVICE, name)
            except Exception as exc:
                self._keyring_failed("read", exc)
            else:
                if stored is not None:
                    return str(stored)
        async with self._file_lock:
            data = await asyncio.to_thread(self._load_lenient)
        found = data.get(name)
        return found if isinstance(found, str) else None

    async def set(self, name: str, value: str) -> None:
        """Store a secret. Raises ``OSError`` when it could be stored nowhere."""
        _check_name(name)
        if not isinstance(value, str):
            raise TypeError("a secret value must be a string")
        if os.environ.get(env_var_name(name)):
            log.debug("secrets: an environment variable overrides the value being stored")
        backend = await self._keyring()
        if backend is not None:
            try:
                await self._keyring_call(backend.set_password, KEYRING_SERVICE, name, value)
            except Exception as exc:
                self._keyring_failed("write", exc)
                # An older keyring value would shadow the file copy written below.
                await self._keyring_delete(name)
            else:
                await self._update_file(_remove(name), best_effort=True)
                return
        await self._update_file(_put(name, value))

    async def delete(self, name: str) -> None:
        """Remove a secret from the keyring and the file (environment variables stay)."""
        _check_name(name)
        await self._keyring_delete(name)
        await self._update_file(_remove(name))

    def view(self, namespace: str) -> SecretsView:
        """A ``SecretsView`` whose names are prefixed with ``"<namespace>."``."""
        _check_name(namespace)
        return _NamespacedSecrets(self, namespace)

    # -- keyring ----------------------------------------------------------------------------

    async def _keyring(self) -> Any:
        """The keyring backend when usable, else None. Detected once, lazily, in a thread."""
        if self._detected:
            return self._backend
        async with self._detect_lock:
            if self._detected:
                return self._backend
            try:
                backend = await asyncio.wait_for(
                    asyncio.to_thread(_usable_keyring), self.keyring_timeout_s
                )
            except Exception as exc:  # TimeoutError included
                backend = None
                log.warning(
                    "secrets: OS keyring detection failed (%s); secrets are stored in %s",
                    type(exc).__name__,
                    self.path,
                )
            else:
                if backend is None:
                    log.info("secrets: no usable OS keyring; secrets are stored in %s", self.path)
                else:
                    log.info("secrets: using the OS keyring (%s)", _backend_name(backend))
            self._backend = backend
            self._detected = True
            return backend

    async def _keyring_call(self, fn: Callable[..., Any], *args: Any) -> Any:
        try:
            return await asyncio.wait_for(asyncio.to_thread(fn, *args), self.keyring_timeout_s)
        except TimeoutError:
            if self._backend is not None:
                self._backend = None
                log.warning(
                    "secrets: the OS keyring did not answer within %.1fs; using %s from now on",
                    self.keyring_timeout_s,
                    self.path,
                )
            raise

    async def _keyring_delete(self, name: str) -> None:
        backend = await self._keyring()
        if backend is None:
            return
        from keyring.errors import PasswordDeleteError

        try:
            await self._keyring_call(backend.delete_password, KEYRING_SERVICE, name)
        except PasswordDeleteError:
            pass  # not stored there
        except Exception as exc:
            self._keyring_failed("delete", exc)

    def _keyring_failed(self, op: str, exc: BaseException) -> None:
        if isinstance(exc, TimeoutError):
            return  # logged once when the keyring was dropped
        # Only the type: backend messages may quote the name.
        self._warn_once(
            ("keyring", op, type(exc).__name__),
            "secrets: OS keyring %s failed (%s); falling back to %s",
            op,
            type(exc).__name__,
            self.path,
        )

    # -- file -------------------------------------------------------------------------------

    async def _update_file(
        self, change: Callable[[dict[str, Any]], bool], *, best_effort: bool = False
    ) -> None:
        async with self._file_lock:
            try:
                await asyncio.to_thread(self._update_sync, change)
            except OSError as exc:
                if not best_effort:
                    raise
                self._warn_once(
                    ("cleanup", type(exc).__name__),
                    "secrets: could not update %s (%s)",
                    self.path,
                    type(exc).__name__,
                )

    def _update_sync(self, change: Callable[[dict[str, Any]], bool]) -> None:
        data, corrupt = self._load()
        if not change(data):
            return
        if corrupt:
            backup = self.path.with_name(f"{self.path.name}.corrupt-{time.time_ns()}")
            os.replace(self.path, backup)
            log.warning("secrets: moved the corrupt %s aside to %s", self.path, backup.name)
        _write_atomic(self.path, data)

    def _load_lenient(self) -> dict[str, Any]:
        try:
            return self._load()[0]
        except OSError as exc:
            self._warn_once(
                ("unreadable", type(exc).__name__),
                "secrets: cannot read %s (%s); treating it as empty",
                self.path,
                type(exc).__name__,
            )
            return {}

    def _load(self) -> tuple[dict[str, Any], bool]:
        """The file's JSON object and whether the file is corrupt. Missing: empty.
        Unreadable: ``OSError`` (a writer must not replace a file it could not read)."""
        try:
            st = self.path.stat()
            raw = self.path.read_bytes()
        except FileNotFoundError:
            return {}, False
        if _POSIX and st.st_mode & 0o077:
            self._warn_once(
                ("mode", st.st_ino),
                "secrets: %s is readable by other users; chmod 600 it",
                self.path,
            )
        reason: str | None = None
        data: Any = None
        try:
            data = json.loads(raw.decode("utf-8-sig"))  # -sig: Notepad writes a BOM
        except UnicodeDecodeError:
            reason = "not UTF-8"
        except json.JSONDecodeError as exc:
            # Position only: the message must not quote the content.
            reason = f"invalid JSON at line {exc.lineno} column {exc.colno}"
        else:
            if not isinstance(data, dict):
                reason = f"top level is a JSON {type(data).__name__}, not an object"
        if reason is not None:
            self._warn_once(
                ("corrupt", st.st_mtime_ns, st.st_size),
                "secrets: %s is corrupt (%s); treating it as empty",
                self.path,
                reason,
            )
            return {}, True
        return data, False

    def _warn_once(self, key: object, msg: str, *args: object) -> None:
        if key in self._warned:
            log.debug(msg, *args)
        else:
            self._warned.add(key)
            log.warning(msg, *args)


class _NamespacedSecrets:
    """``SecretsView`` for one provider or resolver: ``get("username")`` reads
    ``"<ns>.username"``."""

    def __init__(self, store: SecretsStore, namespace: str) -> None:
        self._store = store
        self._namespace = namespace
        self._prefix = f"{namespace}."

    def __repr__(self) -> str:  # namespaces (provider and resolver ids) only
        return f"SecretsView({self._namespace!r})"

    async def get(self, name: str) -> str | None:
        _check_name(name)
        return await self._store.get(self._prefix + name)

    async def set(self, name: str, value: str) -> None:
        _check_name(name)
        await self._store.set(self._prefix + name, value)

    async def delete(self, name: str) -> None:
        _check_name(name)
        await self._store.delete(self._prefix + name)


def _put(name: str, value: str) -> Callable[[dict[str, Any]], bool]:
    def change(data: dict[str, Any]) -> bool:
        if data.get(name) == value:
            return False
        data[name] = value
        return True

    return change


def _remove(name: str) -> Callable[[dict[str, Any]], bool]:
    def change(data: dict[str, Any]) -> bool:
        return data.pop(name, None) is not None

    return change


def _usable_keyring() -> Any:
    """The process's keyring backend, or None when it cannot store anything. Blocking."""
    import keyring
    from keyring.backends import chainer, fail, null

    backend = keyring.get_keyring()
    if isinstance(backend, fail.Keyring | null.Keyring):
        return None
    if isinstance(backend, chainer.ChainerBackend) and not list(backend.backends):
        return None
    return backend


def _backend_name(backend: object) -> str:
    cls = type(backend)
    return f"{cls.__module__}.{cls.__qualname__}"


def _write_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # mkstemp creates the file with mode 0600 on POSIX, so the secrets are never readable
    # by others, not even for a moment.
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        if _POSIX:
            os.chmod(tmp, 0o600)
        _replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _replace(src: str, dst: Path, attempts: int = 5) -> None:
    for attempt in range(attempts):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            # Windows refuses to replace a file another handle has open (a reader, a virus
            # scanner); such locks are short-lived.
            if attempt == attempts - 1:
                raise
            time.sleep(0.05 * (attempt + 1))
