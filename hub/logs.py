"""Logging for the hub: JSON lines or a readable text format, on stderr.

``setup_logging(config.logging)`` configures the root logger (calling it again replaces
the hub's handler, nothing else):

- ``json_logs = true``: one JSON object per line, ``{"ts", "level", "logger", "msg"}``
  plus the record's extra fields (``log.info("...", extra={"provider": "local"})``), and
  ``exc`` / ``stack`` when the record carries a traceback. ``ts`` is UTC ISO 8601.
- ``json_logs = false``: ``2026-10-25 11:02:03.456 INFO     hub.core: message key=value``
  (local time), the traceback on the following lines.
- ``level`` is the root logger's level. httpx and httpcore stay at WARNING or above: they
  log every request URL at INFO, and URLs can carry tokens. aiosqlite stays at INFO or
  above (it logs every statement at DEBUG).

Secrets never reach the output. Extra fields whose names say they hold one (``token``,
``password``, ``totp_secret``, ``cookie``, ...) are masked; ``Bearer <token>`` and
token-like query parameters are masked anywhere in a line; values registered with
``register_secret`` (``hub run`` registers the bridge token) are masked wherever they
appear, in messages, fields and tracebacks alike.
"""

from __future__ import annotations

import json
import logging
import re
import sys
import threading
import time
from datetime import UTC, datetime
from typing import IO, Any

from hub.config import LoggingConfig

MASK = "***"

# Loggers kept at or above these levels whatever the configured level is.
NOISY_LOGGERS: dict[str, int] = {
    "httpx": logging.WARNING,
    "httpcore": logging.WARNING,
    "aiosqlite": logging.INFO,
}

# LogRecord's own attributes: everything else in record.__dict__ came from ``extra``.
_RECORD_ATTRS = frozenset(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}
_JSON_KEYS = frozenset({"ts", "level", "logger", "msg", "exc", "stack"})
_HANDLER_FLAG = "_hub_log_handler"
_MIN_SECRET_CHARS = 6  # shorter registered values would mask ordinary words

_SENSITIVE_KEY_RE = re.compile(
    r"(?:^|[_.-])(?:password|passwd|secret|token|authorization|cookies?|sp_dc|api_?key"
    r"|credentials?)$",
    re.IGNORECASE,
)
_BEARER_RE = re.compile(r"\b(bearer)\s+[A-Za-z0-9._~+/-]+=*", re.IGNORECASE)
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:access_token|refresh_token|token|api_?key|key|password|secret|code|sig"
    r"|signature)=)[^&#\s\"']+",
    re.IGNORECASE,
)

_secrets: set[str] = set()
_secrets_lock = threading.Lock()


def register_secret(value: str | None) -> None:
    """Mask ``value`` wherever it appears in log output from now on."""
    if isinstance(value, str) and len(value) >= _MIN_SECRET_CHARS:
        with _secrets_lock:
            _secrets.add(value)


def forget_secret(value: str | None) -> None:
    with _secrets_lock:
        _secrets.discard(value or "")


def redact(text: str) -> str:
    """``text`` with registered secrets, bearer tokens and token-like query values masked."""
    with _secrets_lock:
        known = sorted(_secrets, key=len, reverse=True)  # longest first: no partial leftovers
    for secret in known:
        if secret in text:
            text = text.replace(secret, MASK)
    text = _BEARER_RE.sub(rf"\1 {MASK}", text)
    if "=" in text:
        text = _QUERY_SECRET_RE.sub(rf"\1{MASK}", text)
    return text


def is_sensitive_key(key: str) -> bool:
    return bool(_SENSITIVE_KEY_RE.search(key))


def _clean(key: str, value: Any) -> Any:
    """A JSON-ready, redacted version of one extra field."""
    if is_sensitive_key(key) and value not in (None, ""):
        return MASK
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, dict):
        return {str(k): _clean(str(k), v) for k, v in value.items()}
    if isinstance(value, list | tuple | set | frozenset):
        return [_clean("", v) for v in value]
    return redact(str(value))


def extra_fields(record: logging.LogRecord) -> dict[str, Any]:
    """The record's ``extra`` fields, redacted, in insertion order."""
    out: dict[str, Any] = {}
    for key, value in record.__dict__.items():
        if key in _RECORD_ATTRS or key.startswith("_"):
            continue
        out[key] = _clean(key, value)
    return out


class JsonFormatter(logging.Formatter):
    """One JSON object per line: ``ts``, ``level``, ``logger``, ``msg``, extra fields."""

    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": redact(record.getMessage()),
        }
        for key, value in extra_fields(record).items():
            # An extra field never overwrites the line's own keys.
            out[f"{key}_" if key in _JSON_KEYS else key] = value
        if record.exc_info:
            out["exc"] = redact(self.formatException(record.exc_info))
        elif record.exc_text:
            out["exc"] = redact(record.exc_text)
        if record.stack_info:
            out["stack"] = redact(self.formatStack(record.stack_info))
        return json.dumps(out, ensure_ascii=False, default=str)


class TextFormatter(logging.Formatter):
    """``2026-10-25 11:02:03.456 INFO     hub.core: message key=value``."""

    def format(self, record: logging.LogRecord) -> str:
        stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(record.created))
        line = f"{stamp}.{int(record.msecs):03d} {record.levelname:<8} {record.name}: "
        line += redact(record.getMessage())
        for key, value in extra_fields(record).items():
            line += f" {key}={_text_value(value)}"
        if record.exc_info:
            line += "\n" + redact(self.formatException(record.exc_info))
        elif record.exc_text:
            line += "\n" + redact(record.exc_text)
        if record.stack_info:
            line += "\n" + redact(self.formatStack(record.stack_info))
        return line


def _text_value(value: Any) -> str:
    if isinstance(value, str):
        if value and not any(c.isspace() or c in '"=' for c in value):
            return value
        return json.dumps(value, ensure_ascii=False)
    return json.dumps(value, ensure_ascii=False, default=str)


def setup_logging(
    config: LoggingConfig | None = None, *, stream: IO[str] | None = None
) -> logging.Handler:
    """Install the hub's handler on the root logger (replacing an earlier one) and set the
    levels. Returns the handler. ``stream`` defaults to stderr."""
    config = config or LoggingConfig()
    level = logging.getLevelNamesMapping()[config.level]
    root = logging.getLogger()
    for old in list(root.handlers):
        if getattr(old, _HANDLER_FLAG, False):
            root.removeHandler(old)
    if stream is None:
        stream = sys.stderr
        # A console that cannot encode a track title must not turn a log line into a
        # "--- Logging error ---" dump.
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(errors="backslashreplace")
            except (ValueError, OSError):
                pass
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter() if config.json_logs else TextFormatter())
    setattr(handler, _HANDLER_FLAG, True)
    root.addHandler(handler)
    root.setLevel(level)
    for name, floor in NOISY_LOGGERS.items():
        logging.getLogger(name).setLevel(max(level, floor))
    logging.captureWarnings(True)
    return handler
