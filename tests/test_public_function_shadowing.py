"""A league package's function that shares its name with a submodule stays a function (ACC-2026-0083)."""

from __future__ import annotations

import ast
import importlib
import types
from pathlib import Path

import pytest

import sportsdataverse

ROOT = Path(sportsdataverse.__file__).parent
#: Documented as ``from sportsdataverse.<league>.<name> import <name>``: the package names the module.
IMPORTED_FROM_THEIR_MODULE = {"nba.nba_enhanced_pbp", "nba.nba_possessions", "nba.nba_rapm", "nba.nba_shot_zones"}
LEAGUES = ["cfb", "mbb", "mlb", "nba", "nbagl", "nfl", "nhl", "pwhl", "wbb", "wnba"]


@pytest.mark.parametrize("league", LEAGUES)
def test_no_public_function_is_hidden_by_its_module(league):
    package = importlib.import_module(f"sportsdataverse.{league}")
    files = list((ROOT / league).glob("*.py"))
    modules = {f.stem for f in files}
    functions = {
        node.name
        for f in files
        for node in ast.parse(f.read_text(encoding="utf-8")).body
        if isinstance(node, ast.FunctionDef) and not node.name.startswith("_")
    }
    hidden = {
        f"{league}.{name}" for name in functions & modules if isinstance(getattr(package, name, None), types.ModuleType)
    }
    assert hidden - IMPORTED_FROM_THEIR_MODULE == set()


def test_nhl_teams_is_the_team_table_function():
    import sportsdataverse.nhl as nhl
    from sportsdataverse.nhl import nhl_loaders_extra
    from sportsdataverse.nhl.nhl_teams import espn_nhl_teams

    assert nhl.nhl_teams is nhl_loaders_extra.nhl_teams
    assert nhl.espn_nhl_teams is espn_nhl_teams
