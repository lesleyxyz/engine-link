"""Old config files keep loading after the Python EAAS edge was retired."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from pydantic import ValidationError

from hub.config import REMOVED_EAAS_KEYS, EaasConfig, load_config

OLD_EAAS = """
[eaas]
software_version = "2.0.0"
discovery_reply = "broadcast"
blob_url_template = '<C:\\x\\{token}.{ext}>'
gettrack_miss_status = "UNAVAILABLE"
event_stream_mode = "push"
record_dir = "captures"
max_message_bytes = 1024
resolve_budget_ms = 700
"""


def test_removed_eaas_keys_are_ignored_with_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "config.toml"
    path.write_text(OLD_EAAS, encoding="utf-8")
    with caplog.at_level(logging.WARNING, logger="hub.config"):
        config = load_config(path)
    assert config.eaas.software_version == "2.0.0"
    assert config.eaas.resolve_budget_ms == 700
    assert config.eaas.blob_url_template == "<C:\\x\\{token}.{ext}>"
    for key in REMOVED_EAAS_KEYS:
        assert not hasattr(config.eaas, key)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    for key in REMOVED_EAAS_KEYS:
        assert key in warnings[0]


def test_no_warning_without_removed_keys(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="hub.config"):
        EaasConfig.model_validate({"resolve_budget_ms": 5})
    assert not caplog.records


def test_unknown_eaas_keys_still_fail() -> None:
    with pytest.raises(ValidationError):
        EaasConfig.model_validate({"resolve_budget_msx": 5})


def test_example_config_loads() -> None:
    example = Path(__file__).resolve().parents[1] / "config.example.toml"
    load_config(example)
