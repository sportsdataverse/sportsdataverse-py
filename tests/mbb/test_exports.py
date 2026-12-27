"""Pin MBB provider precedence and the flat package API."""

import ast
import importlib
import json
import subprocess
import sys
from pathlib import Path

import sportsdataverse as sdv
import sportsdataverse.mbb as mbb


def test_mbb_named_exports_and_generated_providers():
    names = set(mbb.__all__)
    assert len(names) == len(mbb.__all__)
    # Collecting other tests can import submodules such as mbb.ncaa_pbp,
    # attaching them to the package after its initial public surface was built.
    public = subprocess.check_output(
        [
            sys.executable,
            "-c",
            "import json, sportsdataverse.mbb as mbb; "
            "print(json.dumps([name for name in vars(mbb) if not name.startswith('_')]))",
        ],
        cwd=Path(__file__).resolve().parents[2],
    )
    assert names == set(json.loads(public))
    stars = set()
    for node in ast.parse(Path(mbb.__file__).read_text(encoding="utf-8")).body:
        if not isinstance(node, ast.ImportFrom) or node.module == "__future__":
            continue
        provider = importlib.import_module(node.module)
        for item in node.names:
            if item.name == "*":
                stars.add(node.module)
                assert set(provider.__all__) <= names
            else:
                assert getattr(mbb, item.asname or item.name) is getattr(provider, item.name)
    assert stars == {
        "sportsdataverse.mbb.mbb_espn_ext",
        "sportsdataverse.mbb.mbb_fox_ext",
        "sportsdataverse.mbb.mbb_loaders",
        "sportsdataverse.mbb.mbb_yahoo_ext",
    }


def test_mbb_flat_bindings_and_historical_collisions():
    for name in (
        "espn_mbb_teams",
        "mbb_official_seasons",
        "mbb_pregame_projections",
        "mbb_player_game_expected_box",
        "mbb_player_season_box_rates",
        "mbb_player_season_ranks",
        "mbb_ncaa_tournament",
    ):
        assert getattr(sdv, name) is getattr(mbb, name)
    assert mbb.PlayerId is mbb.mbb_rapm.PlayerId
    assert mbb.v0_builders is mbb.mbb_ncaa_team_parsers.v0_builders
    assert mbb.v1_builders is mbb.mbb_ncaa_team_parsers.v1_builders
    assert mbb.LEAGUE_CONSTANTS is mbb.mbb_prediction_constants.LEAGUE_CONSTANTS
    assert mbb.get_constants is mbb.mbb_prediction_constants.get_constants
