"""Check actual resource paths and report the missing path precisely."""

import ast
import inspect
import json
from functools import partial
from importlib import import_module
from pathlib import Path
import shutil

import pytest

from tools.check_installed import (
    BASKETBALL,
    RESOURCES,
    _identity,
    basketball_exports,
    check_files,
    check_imports,
    league_exports,
    compare_exports,
)


def test_wheel_resources(tmp_path):
    root = Path(__file__).resolve().parents[2] / "sportsdataverse"
    for item in RESOURCES:
        path = tmp_path / item
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / item, path)
    check_files(tmp_path)
    (tmp_path / RESOURCES[-1]).unlink()
    with pytest.raises(FileNotFoundError, match="espn_summary"):
        check_files(tmp_path)


def test_basketball_root_winners_and_discovery(monkeypatch):
    import sportsdataverse as sdv
    from sportsdataverse.basketball import plk

    bindings = basketball_exports(sdv)
    assert bindings["parse_plk_games"] == ["sportsdataverse.basketball.plk.plk_parsers", "parse_plk_games"]
    monkeypatch.setattr(sdv, "parse_plk_games", sdv.parse_plk_box_players)
    with pytest.raises(RuntimeError, match="parse_plk_games is shadowed"):
        basketball_exports(sdv)
    monkeypatch.setattr(sdv, "parse_plk_games", plk.parse_plk_games)
    monkeypatch.setattr(plk, "__all__", plk.__all__[:-1])
    with pytest.raises(RuntimeError, match="plk exports differ"):
        basketball_exports(sdv)


@pytest.mark.parametrize("league", BASKETBALL)
def test_static_basketball_exports_match_runtime(league):
    package = import_module(f"sportsdataverse.basketball.{league}")
    tree = ast.parse(Path(package.__file__).read_bytes())
    (declaration,) = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets)
        and isinstance(node.value, ast.List)
        and all(isinstance(element, ast.Constant) for element in node.value.elts)
    ]
    assert ast.literal_eval(declaration) == sorted(package.__all__)


def test_rejects_source_imports_with_local_distribution_metadata(tmp_path):
    from importlib import metadata

    from tools.check_installed import check_origins

    import_module("sportsdataverse")
    installed = metadata.distribution("sportsdataverse")
    with pytest.raises(RuntimeError, match="metadata escaped"):
        check_origins(tmp_path, installed)

    # Keep the real metadata in the target while Python still holds the checkout's modules.
    metadata_dir = tmp_path / "sportsdataverse.dist-info"
    metadata_dir.mkdir()
    # A source checkout can expose egg-info before the wheel on sys.path.
    record = installed.read_text("METADATA") or installed.read_text("PKG-INFO")
    assert record
    (metadata_dir / "METADATA").write_text(record, encoding="utf-8")
    (local,) = metadata.distributions(path=[str(tmp_path)])
    with pytest.raises(RuntimeError, match="escaped the wheel installation:"):
        check_origins(tmp_path, local)


def test_nested_search_path_cannot_point_outside_installation(monkeypatch, tmp_path):
    root = Path(__file__).resolve().parents[2]
    package = import_module("sportsdataverse.pwhl")
    check_imports(root)
    monkeypatch.setattr(package, "__path__", [*package.__path__, str(tmp_path)])
    with pytest.raises(RuntimeError, match=r"sportsdataverse\.pwhl escaped the wheel"):
        check_imports(root)


@pytest.mark.parametrize("league,name", [("wnba", "espn_wnba_draft"), ("pwhl", "pwhl_xg")])
def test_missing_or_shadowed_league_binding_names_the_export(monkeypatch, league, name):
    import sportsdataverse as sdv

    package = import_module(f"sportsdataverse.{league}")
    reference = league_exports(sdv)
    assert f"{league}.{name}" in reference
    assert f"{league}.discovery.{name}" in reference
    monkeypatch.setattr(package, name, sdv.load_mbb_pbp)
    with pytest.raises(RuntimeError, match=name):
        compare_exports(reference, league_exports(sdv))
    monkeypatch.delattr(package, name)
    with pytest.raises(RuntimeError, match=name):
        compare_exports(reference, league_exports(sdv))


@pytest.mark.parametrize(
    "name,key,route,other",
    [("wnba_coach_careers", "league_id", "10", "00"), ("pwhl_xg", "league", "pwhl", "nhl")],
)
def test_same_implementation_with_different_league_is_not_the_same_export(name, key, route, other, monkeypatch):
    import sportsdataverse as sdv

    reference = league_exports(sdv)
    alias = getattr(sdv, name)
    assert json.loads(_identity(alias))["routing"] == {key: route}
    monkeypatch.setitem(alias.keywords, key, other)
    with pytest.raises(RuntimeError, match=name):
        compare_exports(reference, league_exports(sdv))


def test_discovery_compares_call_shape_without_recording_default_values(monkeypatch):
    import sportsdataverse as sdv

    load = sdv.load_wnba_rosters
    reference = league_exports(sdv)
    item = json.loads(reference["wnba.discovery.load_wnba_rosters"])
    assert item["origin"] == f"{load.__module__}.{load.__qualname__}"
    sig = inspect.signature(load)
    param = sig.parameters["return_as_pandas"]
    assert [param.name, param.kind.name, False] in item["parameters"]
    changed = param.replace(kind=inspect.Parameter.KEYWORD_ONLY, default=inspect.Parameter.empty)
    new_signature = sig.replace(parameters=[changed if p is param else p for p in sig.parameters.values()])
    monkeypatch.setattr(load, "__signature__", new_signature, raising=False)
    with pytest.raises(RuntimeError, match="load_wnba_rosters"):
        compare_exports(reference, league_exports(sdv))
    assert "unrelated-value" not in _identity(partial(load, return_as_pandas="unrelated-value"))
