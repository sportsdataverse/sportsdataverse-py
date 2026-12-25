"""Pin the WBB flat API and the providers that win historical name collisions."""

import ast
import importlib
from pathlib import Path

import sportsdataverse as sdv
import sportsdataverse.wbb as wbb


def test_wbb_exposes_only_declared_imports():
    names = set(wbb.__all__)
    assert len(names) == len(wbb.__all__)
    assert names == {name for name in vars(wbb) if not name.startswith("_")}

    # Generated providers own their lists. All other imports must name the
    # exact objects they expose, even if an upstream module gains a helper.
    tree = ast.parse(Path(wbb.__file__).read_text(encoding="utf-8"))
    for node in tree.body:
        if not isinstance(node, ast.ImportFrom) or node.module == "__future__":
            continue
        provider = importlib.import_module(node.module)
        if node.names[0].name == "*":
            assert node.module in {
                "sportsdataverse.wbb.wbb_espn_ext",
                "sportsdataverse.wbb.wbb_fox_ext",
                "sportsdataverse.wbb.wbb_loaders",
                "sportsdataverse.wbb.wbb_yahoo_ext",
            }
            assert set(provider.__all__) <= names
        else:
            for item in node.names:
                assert getattr(wbb, item.name) is getattr(provider, item.name)


def test_wbb_aliases_and_flat_package_bindings():
    for name in (
        "espn_wbb_teams",
        "espn_wbb_scoreboard",
        "espn_wbb_schedule",
        "espn_wbb_game_rosters",
        "wbb_adjusted_breakdowns",
        "wbb_adjustment_ledger",
        "wbb_teams",
        "project_bracket",
    ):
        assert getattr(sdv, name) is getattr(wbb, name)
    assert wbb.espn_wbb_teams is wbb.wbb_teams.espn_wbb_teams
    assert wbb.v0_builders is wbb.wbb_ncaa_team_parsers.v0_builders
    assert wbb.v1_builders is wbb.wbb_ncaa_team_parsers.v1_builders
    assert wbb.LEAGUE_CONSTANTS is wbb.wbb_shot_quality_constants.LEAGUE_CONSTANTS
    assert wbb.get_constants is wbb.wbb_shot_quality_constants.get_constants
