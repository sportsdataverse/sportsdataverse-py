"""Exercise signatures, module declarations and re-exports against the installed source tree."""

import inspect
import sys
from pathlib import Path

import pytest

from sportsdataverse import download
from sportsdataverse.wnba import wnba_stats_parsers as parsers
from tools import compare_exports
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


def test_loader_contracts_cover_captured_and_absent_releases():
    from tools.compare_exports import _loader_cases

    probes = _loader_cases(Path(__file__).resolve().parents[2] / "tests/fixtures/espn")
    for backend in ("polars", "pandas"):
        filled = probes[f"load_mbb_pbp.release.{backend}"]
        assert filled["rows"] == 284
        assert set(filled["keys"]["game_id"]) == {401574445}
        empty = probes[f"load_mbb_pbp.absent.{backend}"]
        assert empty["rows"] == 0 and empty["schema"]
        assert "UserWarning" in empty["warnings"]
    arrow = dict(probes["load_mbb_pbp.release.polars.arrow"])
    assert arrow["game_id"] == "int32"
    assert arrow["play_id"] == "int64"


def test_unstamped_or_ambiguous_nba_releases_are_never_verified():
    from tools.verified_nba_release import alignment

    for count in (0, 1, 2):
        with pytest.raises(ValueError):
            alignment({"dataset": "nba_player_impact", "seasons": [{"season": 2025}] * count}, 2025)


def test_loader_domain_error_is_compared_instead_of_stopping_the_report():
    from unittest.mock import patch

    from sportsdataverse.errors import NoDataError
    from tools.compare_exports import _loader_cases

    with patch("sportsdataverse.load_mbb_pbp", side_effect=NoDataError("No games")):
        cases = _loader_cases(Path(__file__).resolve().parents[2] / "tests/fixtures/espn")
    errors = [record for key, record in cases.items() if key.startswith("load_mbb_pbp.") and not key.endswith(".alias")]
    assert len(errors) == 4
    assert all(record == {"raises": "NoDataError"} for record in errors)


def test_report_records_id_and_empty_schema_drift(tmp_path, monkeypatch):
    import json

    import polars as pl
    import sportsdataverse as sdv

    fixtures = Path(__file__).resolve().parents[2] / "tests/fixtures/espn"
    baseline = compare_exports._loader_cases(fixtures)
    load = sdv.load_mbb_pbp

    def changed(*args, **kwargs):
        frame = load(*args, **kwargs)
        if isinstance(frame, pl.DataFrame):
            return frame.drop("play_id") if frame.is_empty() else frame.with_columns(pl.col("game_id").cast(pl.Int64))
        return frame

    monkeypatch.setattr(sdv, "load_mbb_pbp", changed)
    candidate = compare_exports._loader_cases(fixtures)
    report = tmp_path / "compatibility.json"
    monkeypatch.setattr(
        sys,
        "argv",
        ["compare_exports", "mbb", "--base", "before", "--fixtures", str(fixtures), "--report", str(report)],
    )
    monkeypatch.setattr(compare_exports, "_read", lambda *args: {})
    monkeypatch.setattr(
        compare_exports, "_read_probes", lambda root, _: baseline if root == Path("before") else candidate
    )
    assert compare_exports.main() == 1
    changes = json.loads(report.read_text(encoding="utf8"))["behavior"]
    assert changes["load_mbb_pbp.alias"] == [True, False]
    assert set(changes) == {
        "load_mbb_pbp.alias",
        "load_mbb_pbp.release.polars",
        "load_mbb_pbp.release.polars.arrow",
        "load_mbb_pbp.absent.polars",
        "load_mbb_pbp.absent.polars.arrow",
    }
    assert [dict(schema)["game_id"] for schema in changes["load_mbb_pbp.release.polars.arrow"]] == ["int32", "int64"]
    assert ["play_id" in dict(record["schema"]) for record in changes["load_mbb_pbp.absent.polars"]] == [True, False]


def test_public_release_captures_and_empty_shapes():
    from tools.compare_exports import _loader_cases

    cases = _loader_cases(Path(__file__).resolve().parents[2] / "tests/fixtures/espn")
    for name in (
        "load_cfb_schedule",
        "load_wnba_rosters",
        "load_pwhl_player_boxscores",
        "load_pwhl_skater_boxscores",
        "load_pwhl_goalie_boxscores",
    ):
        assert cases[name + ".alias"] is True
        for output in ("polars", "pandas"):
            assert cases[f"{name}.release.{output}"]["rows"] > 0
            assert cases[f"{name}.absent.{output}"]["rows"] == 0
            assert cases[f"{name}.absent.{output}"]["schema"]
        if "pwhl" in name:
            assert dict(cases[f"{name}.release.polars"]["schema"])["player_id"] == "String"


_ROOT = Path(__file__).resolve().parents[2]
_LEAF = "wnba.wnba_stats_parsers"


@pytest.mark.parametrize("name", ["../wnba", "wnba..wnba_stats_parsers", "wnba/wnba_stats_parsers"])
def test_module_paths_are_relative_import_names(name):
    with pytest.raises(ValueError, match="invalid module path"):
        compare_exports._snapshot(_ROOT, name)


def test_leaf_must_come_from_requested_source(tmp_path):
    expected = tmp_path / Path(parsers.__file__).name
    expected.write_bytes(Path(parsers.__file__).read_bytes())
    with pytest.raises(RuntimeError, match=parsers.__name__):
        compare_exports._checked_module(parsers.__name__, expected)


@pytest.mark.parametrize("invalid", ["duplicate", "non-string", "removed"])
def test_literal_diagnostics_identify_bad_export(tmp_path, invalid):
    # Mutate a copy of the real declaration without importing the edited module.
    import ast

    tree = ast.parse(Path(parsers.__file__).read_bytes())
    declaration = next(node for node in tree.body if isinstance(node, ast.Assign) and node.targets[0].id == "__all__")
    original = declaration.value.elts[0]
    if invalid == "duplicate":
        declaration.value.elts.append(original)
        error = f"duplicate exports.*{original.value}"
    elif invalid == "non-string":
        declaration.value.elts.append(ast.Constant(None))
        error = f"non-string export.*{parsers.__name__}"
    else:
        declaration.value.elts.pop(0)
        error = f"runtime exports differ.*{original.value}"
    source = tmp_path / Path(parsers.__file__).name
    source.write_text(ast.unparse(tree), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        compare_exports._names(parsers, source)


def test_unbound_export_names_the_leaf(monkeypatch):
    monkeypatch.setattr(sys, "path", sys.path.copy())
    name = parsers.__all__[0]
    monkeypatch.delattr(parsers, name)
    with pytest.raises(ValueError, match=f"unbound export: {parsers.__name__}.{name}"):
        compare_exports._snapshot(_ROOT, _LEAF)


def test_reordering_wnba_aliases_preserves_snapshot(monkeypatch):
    from sportsdataverse.nba import nba_stats_parsers

    monkeypatch.setattr(sys, "path", sys.path.copy())
    before = compare_exports._snapshot(_ROOT, _LEAF)
    monkeypatch.setattr(parsers, "__all__", list(reversed(parsers.__all__)))
    assert compare_exports._snapshot(_ROOT, _LEAF) == before
    for name in parsers.__all__:
        origin = getattr(nba_stats_parsers, name.replace("wnba", "nba"))
        assert getattr(parsers, name) is origin
        assert before[f"{parsers.__name__}.{name}"][1:3] == [origin.__module__, origin.__qualname__]


def test_nested_comparison_tracks_parent_and_root_in_both_orders():
    module = "wnba.wnba_tracking_value"
    bindings = _read(_ROOT, module)
    assert _read(_ROOT, module, league_first=True) == bindings
    name = "wnba_tracking_pass_value"
    leaf = f"sportsdataverse.{module}.{name}"
    assert bindings[leaf][4] == leaf
    assert bindings[leaf] == bindings[f"sportsdataverse.wnba.{name}"] == bindings[f"sportsdataverse.{name}"]
    # Restore a different real function at the parent only. Only that scope should report a collision.
    bindings[f"sportsdataverse.wnba.{name}"] = bindings["sportsdataverse.wnba.wnba_tracking_drive_value"]
    report = compare_exports._collision_report(bindings, module)
    assert name in report["parent_collisions"]["wnba"]
    assert name not in report["collisions"]
    assert "parent_collisions" not in compare_exports._collision_report(bindings, "wnba")


def test_fox_registered_names_extend_the_literal_list(monkeypatch):
    from sportsdataverse.mbb import mbb_fox_ext

    source = Path(mbb_fox_ext.__file__)
    names = compare_exports._names(mbb_fox_ext, source)
    assert "fox_mbb_event_matchup" in names
    literal, extended = compare_exports._literal_exports(source, mbb_fox_ext.__name__)
    assert extended and set(literal) < set(names)
    monkeypatch.setattr(mbb_fox_ext, "__all__", [name for name in names if name != literal[0]])
    with pytest.raises(ValueError, match="literal and runtime exports differ"):
        compare_exports._names(mbb_fox_ext, source)


@pytest.mark.parametrize("method", ["append", "extend"])
def test_fox_registration_methods_preserve_the_literal_floor(tmp_path, monkeypatch, method):
    from sportsdataverse.mbb import mbb_fox_ext

    source = Path(mbb_fox_ext.__file__)
    literal, _ = compare_exports._literal_exports(source, mbb_fox_ext.__name__)
    registration = 'register_league_endpoints(_SPORT, "mbb", globals())'
    replacement = (
        f"for _name in {registration}:\n    __all__.append(_name)"
        if method == "append"
        else f"__all__.extend({registration})"
    )
    rewritten = tmp_path / source.name
    rewritten.write_text(
        source.read_text(encoding="utf-8").replace(f"__all__ += {registration}", replacement), encoding="utf-8"
    )
    assert compare_exports._names(mbb_fox_ext, rewritten) == mbb_fox_ext.__all__
    monkeypatch.setattr(mbb_fox_ext, "__all__", [n for n in mbb_fox_ext.__all__ if n != literal[0]])
    with pytest.raises(ValueError, match=literal[0]):
        compare_exports._names(mbb_fox_ext, rewritten)


def test_wnba_stats_declaration_order_does_not_set_discovery_order(monkeypatch):
    import sportsdataverse as sdv
    from sportsdataverse.wnba import wnba_stats

    original = sdv.list_functions("wnba")
    assert set(wnba_stats.__all__).issubset(original)
    monkeypatch.setattr(wnba_stats, "__all__", list(reversed(wnba_stats.__all__)))
    assert sdv.list_functions("wnba") == sorted(original) == original
