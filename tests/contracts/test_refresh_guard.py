"""Refreshes never lower a committed floor, or raise a ceiling, silently."""

from __future__ import annotations

import json

import pytest

from tools.validation.checks import pbp_integrity
from tools.validation.checks._refresh_guard import lower_is_worse, parse_accept, write_guarded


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


def test_accepting_named_paths_still_refuses_the_rest(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"ceilings": {"down_skips": {"2026": 464}, "garbled": {"2026": 5}}}))
    worse = lambda p, o, n: n > o  # noqa: E731
    new = {"ceilings": {"down_skips": {"2026": 723}, "garbled": {"2026": 6}}}
    assert write_guarded(path, new, worse, accept_worse=("ceilings/garbled",)) == 3
    assert write_guarded(path, new, worse, accept_worse=("ceilings/garbled", "ceilings/down_skips")) == 0


def test_a_nan_floor_is_worse(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"floors": {"rush": {"2024": 90.0}}}))
    assert write_guarded(path, {"floors": {"rush": {"2024": float("nan")}}}, lower_is_worse, accept_worse=False) == 3


def test_parse_accept():
    assert parse_accept(["--refresh", "x"]) == (["--refresh", "x"], False)
    assert parse_accept(["--accept-worse", "--refresh", "x"]) == (["--refresh", "x"], True)
    assert parse_accept(["--accept-worse=a/b,c", "--refresh", "x"]) == (["--refresh", "x"], ("a/b", "c"))


def test_scopes_match_whole_segments_and_ignore_empties(tmp_path):
    path = tmp_path / "floors.json"
    path.write_text(json.dumps({"floors": {"a": 90.0}, "floors_complete": {"a": 90.0}}))
    new = {"floors": {"a": 80.0}, "floors_complete": {"a": 80.0}}
    assert write_guarded(path, new, lower_is_worse, accept_worse=("floors",)) == 3
    assert write_guarded(path, new, lower_is_worse, accept_worse=("floors", "")) == 3
    assert write_guarded(path, new, lower_is_worse, accept_worse=("floors", "floors_complete")) == 0


def test_a_one_game_rise_in_a_ceiling_rate_is_worse():
    old = {"games": {"2026": 923}}
    new = {"games": {"2026": 924}}
    assert pbp_integrity.ceiling_rose(old, new)(("ceilings", "down_skips", "2026"), 464, 465)


def _cfb(tmp_path, name="cfb_pbp.json"):
    source = pbp_integrity.floor_path("cfb_pbp").with_name(name)
    path = tmp_path / source.name
    path.write_bytes(source.read_bytes())
    return path, json.loads(path.read_bytes())


def test_widening_tolerance_requires_its_own_scope(tmp_path):
    path, new = _cfb(tmp_path)
    new["tolerance_pp"] += 1
    assert write_guarded(path, new, lower_is_worse, accept_worse=("floors",)) == 3
    assert write_guarded(path, new, lower_is_worse, accept_worse=("tolerance_pp",)) == 0


def test_shrinking_a_season_is_visible_even_when_rates_improve(tmp_path):
    path, new = _cfb(tmp_path, "cfb_pbp_integrity.json")
    old = json.loads(path.read_bytes())
    new["games"]["2026"] -= 1
    for counts in new["ceilings"].values():
        counts["2026"] = 0
    worse = pbp_integrity.ceiling_rose(old, new)
    assert write_guarded(path, new, worse, accept_worse=("ceilings",)) == 3
    assert write_guarded(path, new, worse, accept_worse=("games/2026",)) == 0


@pytest.mark.parametrize("count", [0, False, None, 0.5])
def test_invalid_game_denominators_cannot_be_approved(tmp_path, count):
    path, new = _cfb(tmp_path, "cfb_pbp_integrity.json")
    old = path.read_bytes()
    new["games"]["2026"] = count
    assert write_guarded(path, new, pbp_integrity.ceiling_rose(json.loads(old), new), accept_worse=True) == 3
    assert path.read_bytes() == old


def test_a_refresh_cannot_retarget_an_existing_baseline(tmp_path):
    path, new = _cfb(tmp_path)
    old = path.read_bytes()
    new["dataset"] = "nfl_pbp"
    assert write_guarded(path, new, lower_is_worse, accept_worse=True) == 3
    assert path.read_bytes() == old


@pytest.mark.parametrize("suffix", [":away", "/away"])
def test_scopes_match_actual_keys_instead_of_rendered_messages(tmp_path, suffix):
    path, new = _cfb(tmp_path)
    floors = new["floors"]
    floors["completions" + suffix] = floors.pop("completions")
    path.write_text(json.dumps(new))
    floors["completions" + suffix]["2004"] -= 1
    assert write_guarded(path, new, lower_is_worse, accept_worse=("floors/completions",)) == 3


@pytest.mark.parametrize("broken", [float("nan"), float("inf"), object()])
def test_malformed_new_cells_survive_neither_initial_write_nor_override(tmp_path, broken):
    path, new = _cfb(tmp_path)
    old = path.read_bytes()
    new["floors"]["completions"]["2027"] = broken
    fresh = tmp_path / "new.json"
    for target in (path, fresh):
        assert write_guarded(target, new, lower_is_worse, accept_worse=True) == 3
    assert path.read_bytes() == old
    assert not fresh.exists()


@pytest.mark.parametrize("prefix", [b'"tolerance_pp": 0, ', b'"bad": NaN, '])
def test_ambiguous_committed_json_stays_untouched(tmp_path, prefix):
    path, new = _cfb(tmp_path)
    old = path.read_bytes().replace(b'"tolerance_pp":', prefix + b'"tolerance_pp":')
    path.write_bytes(old)
    assert write_guarded(path, new, lower_is_worse, accept_worse=True) == 3
    assert path.read_bytes() == old


def test_interrupted_replace_preserves_original_and_cleans_up(tmp_path, monkeypatch):
    path, new = _cfb(tmp_path)
    old = path.read_bytes()

    def fail_replace(self, target):
        raise OSError("replace failed")

    monkeypatch.setattr(type(path), "replace", fail_replace)
    with pytest.raises(OSError, match="replace failed"):
        write_guarded(path, new, lower_is_worse, accept_worse=False)
    assert path.read_bytes() == old
    assert list(tmp_path.iterdir()) == [path]
