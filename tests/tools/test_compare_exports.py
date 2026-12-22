"""Exercise signature comparisons against the public download helper."""

import inspect
from pathlib import Path

from sportsdataverse import download
from tools.compare_exports import _changes, _collisions, _read, _read_probes, _signature


def test_unordered_retry_codes_compare_by_value(monkeypatch):
    original = _signature(download)
    sig = inspect.signature(download)
    statuses = sig.parameters["retry_statuses"].default

    def with_default(value):
        parameters = [p.replace(default=value) if p.name == "retry_statuses" else p for p in sig.parameters.values()]
        monkeypatch.setattr(download, "__signature__", sig.replace(parameters=parameters), raising=False)
        return _signature(download)

    assert with_default(frozenset(reversed(sorted(statuses)))) == original
    assert with_default(statuses - {408}) != original
    assert with_default(set(statuses)) != original


def test_fresh_import_orders_preserve_aliases_and_public_helpers():
    checkout = Path(__file__).resolve().parents[2]
    bindings = _read(checkout, "nfl")
    assert _read(checkout, "nfl", league_first=True) == bindings
    for name in ("cache", "find", "discover"):
        assert bindings[f"sportsdataverse.{name}"][2] == f"sportsdataverse.{name}"
    assert bindings["sportsdataverse.clear_cache"][1] == "sportsdataverse.cache"
    assert bindings["sportsdataverse.find_team"][1] == "sportsdataverse.find"


def test_reports_binding_signature_and_alias_drift_separately():
    name = "sportsdataverse.calculate_epa"
    league = "sportsdataverse.cfb.calculate_epa"
    original = ["function", "cfb", "calculate_epa", "(frame)", league, "(frame)"]
    current = ["function", "nfl", "calculate_epa", "(frame, strict=True)", name, "(frame, strict=True)"]
    before = {name: original, league: original, "old": original}
    after = {name: current, league: original, "new": current}
    assert _collisions(before, "cfb") == []
    assert _collisions(after, "cfb") == ["calculate_epa"]
    assert _changes(before, after) == {
        "added": ["new"],
        "removed": ["old"],
        "signature": [name],
        "rebound": [name],
        "alias": [name],
        "call_shape": [name],
    }


def test_behavior_probe_uses_real_scoreboards_and_captures_lookup_errors():
    checkout = Path(__file__).resolve().parents[2]
    probes = _read_probes(checkout, checkout / "tests/fixtures/espn")
    assert probes["find_team.unknown_league"] == {"raises": "ValueError"}
    for name in ("scoreboard_nba.json", "scoreboard_nfl.json"):
        assert probes[name]["rows"] > 0
        assert ["game_id", "Int64"] in probes[name]["schema"]
