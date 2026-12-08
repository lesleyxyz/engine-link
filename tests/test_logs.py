"""hub/logs.py: JSON and text log lines, levels, and keeping secrets out of the output."""

from __future__ import annotations

import io
import json
import logging
import re
from collections.abc import Iterator
from datetime import datetime

import pytest

from hub.config import LoggingConfig
from hub.logs import (
    MASK,
    NOISY_LOGGERS,
    JsonFormatter,
    TextFormatter,
    forget_secret,
    redact,
    register_secret,
    setup_logging,
)

log = logging.getLogger("hub.test")


@pytest.fixture(autouse=True)
def restore_logging() -> Iterator[None]:
    """setup_logging changes process-wide state; put it back after each test."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    noisy = {name: logging.getLogger(name).level for name in NOISY_LOGGERS}
    yield
    for handler in list(root.handlers):
        if handler not in handlers:
            root.removeHandler(handler)
    root.setLevel(level)
    for name, value in noisy.items():
        logging.getLogger(name).setLevel(value)
    logging.captureWarnings(False)


def json_lines(buf: io.StringIO) -> list[dict[str, object]]:
    return [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]


def test_json_lines() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(level="INFO", json_logs=True), stream=buf)
    log.info("hello %s", "world", extra={"provider": "local", "count": 3, "ok": True})
    log.debug("not shown")
    [line] = json_lines(buf)
    assert line["msg"] == "hello world"
    assert line["level"] == "INFO"
    assert line["logger"] == "hub.test"
    assert line["provider"] == "local" and line["count"] == 3 and line["ok"] is True
    ts = str(line["ts"])
    assert ts.endswith("Z")
    assert datetime.fromisoformat(ts.replace("Z", "+00:00")).utcoffset() is not None
    assert set(line) == {"ts", "level", "logger", "msg", "provider", "count", "ok"}


def test_json_extra_fields_never_replace_the_line_keys() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(json_logs=True), stream=buf)
    log.warning("x", extra={"level": "fake", "ts": 1, "logger": "y", "obj": object()})
    [line] = json_lines(buf)
    assert line["level"] == "WARNING" and line["logger"] == "hub.test"
    assert line["level_"] == "fake" and line["ts_"] == 1 and line["logger_"] == "y"
    assert str(line["obj"]).startswith("<object object")


def test_json_exception_and_unicode() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(json_logs=True), stream=buf)
    try:
        1 / 0  # noqa: B018
    except ZeroDivisionError:
        log.exception("Björk – failed")
    [line] = json_lines(buf)
    assert line["msg"] == "Björk – failed"
    assert line["level"] == "ERROR"
    assert "ZeroDivisionError" in str(line["exc"])
    assert "Björk" in buf.getvalue()  # not \u-escaped


def test_text_lines() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(level="DEBUG", json_logs=False), stream=buf)
    log.debug("hello", extra={"key": "8A", "spaced": "a b", "n": 2, "group": {"a": 1}})
    try:
        raise ValueError("boom")
    except ValueError:
        log.error("it broke", exc_info=True)
    first, second, *rest = buf.getvalue().splitlines()
    assert re.fullmatch(
        r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3} DEBUG    hub\.test: hello"
        r' key=8A spaced="a b" n=2 group=\{"a": 1\}',
        first,
    ), first
    assert " ERROR    hub.test: it broke" in second
    assert any("ValueError: boom" in line for line in rest)


def test_levels_and_noisy_loggers() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(level="DEBUG", json_logs=True), stream=buf)
    assert logging.getLogger().level == logging.DEBUG
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING
    assert logging.getLogger("aiosqlite").level == logging.INFO
    logging.getLogger("httpx").info("GET https://example.com/?token=abc")
    assert buf.getvalue() == ""
    setup_logging(LoggingConfig(level="ERROR", json_logs=True), stream=buf)
    assert logging.getLogger().level == logging.ERROR
    assert logging.getLogger("httpx").level == logging.ERROR  # never below the root level


def test_setup_replaces_only_its_own_handler() -> None:
    other = logging.NullHandler()
    root = logging.getLogger()
    root.addHandler(other)
    try:
        first = setup_logging(LoggingConfig(), stream=io.StringIO())
        second = setup_logging(LoggingConfig(), stream=io.StringIO())
        assert second in root.handlers and first not in root.handlers
        assert other in root.handlers
        assert isinstance(second.formatter, JsonFormatter)
        third = setup_logging(LoggingConfig(json_logs=False), stream=io.StringIO())
        assert isinstance(third.formatter, TextFormatter)
        assert second not in root.handlers
    finally:
        root.removeHandler(other)


def test_sensitive_fields_are_masked() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(json_logs=True), stream=buf)
    log.info(
        "login",
        extra={
            "password": "hunter2!",
            "token": "abc",
            "bridge_token": "def",
            "totp_secret": "ghi",
            "sp_dc": "jkl",
            "api_key": "mno",
            "cookie": "pqr",
            "headers": {"Authorization": "Bearer xyz", "Accept": "*/*"},
            "key": "8A",  # a musical key, not a secret
            "tokens": 3,
            "empty_password": "",
        },
    )
    [line] = json_lines(buf)
    for name in ("password", "token", "bridge_token", "totp_secret", "sp_dc", "api_key", "cookie"):
        assert line[name] == MASK, name
    assert line["headers"] == {"Authorization": MASK, "Accept": "*/*"}
    assert line["key"] == "8A" and line["tokens"] == 3 and line["empty_password"] == ""
    for secret in ("hunter2!", "xyz", "jkl", "mno"):
        assert secret not in buf.getvalue()


def test_bearer_tokens_and_query_secrets_are_masked() -> None:
    assert redact("Authorization: Bearer abc.DEF-123_456/x+y==") == f"Authorization: Bearer {MASK}"
    assert redact("bearer   tok") == f"bearer {MASK}"
    assert (
        redact("GET https://api.example/x?access_token=abc&q=daft&code=XYZ#frag")
        == f"GET https://api.example/x?access_token={MASK}&q=daft&code={MASK}#frag"
    )
    assert redact("plain text, key=8A") == "plain text, key=8A"


def test_registered_secrets_are_masked_everywhere() -> None:
    buf = io.StringIO()
    setup_logging(LoggingConfig(json_logs=False), stream=buf)
    secret = "s3cr3t-bridge-token"
    register_secret(secret)
    register_secret("abc")  # too short to mask safely: ignored
    try:
        try:
            raise RuntimeError(f"failed with {secret}")
        except RuntimeError:
            log.exception("token %s leaked", secret, extra={"url": f"http://x/?t={secret}"})
        log.info("abc stays")
    finally:
        forget_secret(secret)
        forget_secret("abc")
    out = buf.getvalue()
    assert secret not in out
    assert out.count(MASK) >= 3  # message, field and traceback
    assert "abc stays" in out
    assert redact(secret) == secret  # forgotten


def test_redact_prefers_the_longest_secret() -> None:
    register_secret("abcdef")
    register_secret("abcdef-ghijkl")
    try:
        assert redact("x abcdef-ghijkl y") == f"x {MASK} y"
    finally:
        forget_secret("abcdef")
        forget_secret("abcdef-ghijkl")
