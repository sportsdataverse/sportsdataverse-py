"""Refreshes never lower a committed floor, or raise a ceiling, silently."""

from __future__ import annotations

import json

from tools.validation.checks import pbp_integrity
from tools.validation.checks._refresh_guard import lower_is_worse, write_guarded


def test_a_lower_floor_is_refused_until_accepted(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"tolerance_pp": 2.0, "floors": {"rush": {"2024": 90.0, "2025": 80.0}}}))
    new = {"tolerance_pp": 1.0, "floors": {"rush": {"2024": 91.0, "2025": 79.5}}}
    assert write_guarded(path, new, lower_is_worse, accept_worse=False) == 3
    assert json.loads(path.read_text())["floors"]["rush"]["2025"] == 80.0
    assert write_guarded(path, new, lower_is_worse, accept_worse=True) == 0
    assert json.loads(path.read_text())["floors"]["rush"]["2025"] == 79.5


def test_a_removed_floor_is_refused(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"floors": {"rush": {"2024": 90.0}}}))
    assert write_guarded(path, {"floors": {"rush": {}}}, lower_is_worse, accept_worse=False) == 3


def test_higher_floors_are_written(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"floors": {"rush": {"2024": 90.0}}}))
    assert write_guarded(path, {"floors": {"rush": {"2024": 95.0}}}, lower_is_worse, accept_worse=False) == 0


def test_held_ceilings_survive_a_refresh():
    """down_skips 2026 was held at the old per-game rate: 225 at 448 games is 464 at 923."""
    committed = json.loads(pbp_integrity.floor_path("cfb_pbp").read_text(encoding="utf-8"))
    assert committed["ceilings"]["down_skips"]["2026"] == 464
    remeasured = json.loads(json.dumps(committed))
    remeasured["ceilings"]["down_skips"]["2026"] = 723
    worse = pbp_integrity.ceiling_rose(committed, remeasured)
    assert worse(("ceilings", "down_skips", "2026"), 464, 723)
    # The same per-game rate on a grown season is not worse.
    grown = json.loads(json.dumps(committed))
    grown["games"]["2026"] = 1846
    assert not pbp_integrity.ceiling_rose(committed, grown)(("ceilings", "down_skips", "2026"), 464, 928)
