"""Fit hints between a request and the reference load (hub/party/fit.py)."""

from __future__ import annotations

import math

import pytest

from hub.party.fit import bpm_delta_pct, fit, key_relation, parse_camelot


@pytest.mark.parametrize(
    ("a", "b", "relation"),
    [
        ("8A", "8A", "same"),
        ("8A", "9A", "adjacent"),
        ("8A", "7A", "adjacent"),
        ("12B", "1B", "adjacent"),  # around the wheel
        ("8A", "8B", "relative"),
        ("8A", "9B", "diagonal"),
        ("1A", "12B", "diagonal"),
        ("8A", "10A", "clash"),
        ("8A", "2B", "clash"),
        ("A min", "8A", "same"),  # key text through musickeys
        ("08a", "C maj", "relative"),
        ("Am", "Em", "adjacent"),
    ],
)
def test_key_relations(a: str, b: str, relation: str) -> None:
    assert key_relation(a, b) == relation
    assert key_relation(b, a) == relation


def test_unknown_keys() -> None:
    assert parse_camelot("13A") is None
    assert parse_camelot("") is None
    assert key_relation("8A", None) is None
    assert key_relation("nonsense", "8A") is None


def test_bpm_delta_counts_half_and_double_time() -> None:
    assert bpm_delta_pct(125.0, 128.0) == 2.4
    assert bpm_delta_pct(128.0, 125.0) == 2.3  # absolute, in percent of the reference
    assert bpm_delta_pct(174.0, 87.0) == 0.0
    assert bpm_delta_pct(85.0, 172.0) == 1.2  # 172 / 2 = 86
    for bad in (None, 0.0, -120.0, math.nan, math.inf, 999.0):
        assert bpm_delta_pct(125.0, bad) is None
        assert bpm_delta_pct(bad, 125.0) is None


def test_fit_scores_and_labels() -> None:
    great = fit(125.0, "8A", 126.0, "9A")  # 0.8 %: 60, adjacent: 32
    assert (great.score, great.label, great.key_relation) == (92, "great", "adjacent")
    assert great.bpm_delta_pct == 0.8

    ok = fit(120.0, "8A", 126.0, "9B")  # 5 %: 30, diagonal: 20
    assert (ok.score, ok.label) == (50, "ok")

    clash = fit(120.0, "8A", 150.0, "2B")
    assert (clash.score, clash.label, clash.key_relation) == (0, "clash", "clash")

    edge = fit(100.0, None, 102.0, None)  # exactly 2 %: still the top tempo band
    assert (edge.score, edge.label, edge.key_relation) == (100, "great", None)


def test_one_known_part_is_scaled_to_100() -> None:
    key_only = fit(None, "8A", 128.0, "9A")  # 32 of 40
    assert (key_only.score, key_only.label, key_only.bpm_delta_pct) == (80, "good", None)
    tempo_only = fit(125.0, "8A", 128.0, None)  # 2.4 %: 45 of 60
    assert (tempo_only.score, tempo_only.label) == (75, "good")
    unknown = fit(None, None, 128.0, "8A")
    assert (unknown.score, unknown.label) == (0, "unknown")
    assert unknown.bpm_delta_pct is None and unknown.key_relation is None
