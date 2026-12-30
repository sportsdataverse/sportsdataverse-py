"""Check root exports. To audit the exact mypy diagnostics and winning types, run::

SDV_CHECK_ROOT_TYPES=1 python -m pytest tests/contracts/test_root_exports.py
"""

import ast
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_INIT = Path("sportsdataverse/__init__.py")
_SOURCE = (_ROOT / _INIT).read_text(encoding="utf-8")
_TREE = ast.parse(_SOURCE)
_IGNORE = "  # type: ignore[assignment]"

# Ordered providers for names with multiple distinct bindings. Include the
# final explicit cache bindings. Re-exporting one shared object is harmless.
_COLLISIONS = {
    "cfb mbb baseball.college_baseball baseball.college_softball": "PBP_SCHEMA",
    "cfb mbb mlb nba nhl wbb wnba": "datetime",
    "cfb mbb nba nfl nhl wbb": "predict_margin predict_total win_prob_from_margin",
    "cfb mbb nba nfl nhl wbb wnba": "scoreboard_event_parsing",
    "cfb mbb wbb": "OFFICIALS_SCHEMA",
    "cfb mbb wbb baseball.college_baseball baseball.college_softball": "LINESCORE_SCHEMA TEAM_STATS_SCHEMA",
    "cfb nfl": (
        "CP_FEATURES calculate_completion_probability calculate_epa calculate_expected_points "
        "calculate_win_probability calculate_wpa calculate_xpass defense_score_vec efficiency_ratings "
        "end_change_vec ep_class_to_score_mapping fei_ratings get_2pt_probs get_4th_down_probs get_fg_wp "
        "get_go_wp get_punt_wp int_vec kickoff_turnovers kickoff_vec logger model_vars normalplay "
        "offense_score_vec penalty punt_vec qbr_model qbr_model_file qbr_vars scores_vec "
        "special_teams_ratings turnover_vec"
    ),
    "mbb nba nhl pwhl wbb": "LEAGUE_CONSTANTS LeagueConstants as_of_ratings_split",
    "mbb nba nhl wbb": "get_constants in_game_features",
    "mbb nba wbb": "adjust_efficiency raw_game_efficiency",
    "mbb nfl wbb": "get_config reset_config update_config",
    "mbb wbb": "PlayerId simulate_game",
    "nba nfl": "Callable",
    "nba nhl": "year_to_season",
    "nba wnba": "score_shot_xpoints shooter_talent",
    "nfl cache": "clear_cache",
    "nfl root": "cache",
}

# Assignment checks are directional. Only this subset needs exceptions.
_DIAGNOSTICS = {
    "cfb": (
        "calculate_completion_probability calculate_expected_points calculate_win_probability "
        "calculate_xpass datetime efficiency_ratings fei_ratings predict_margin predict_total "
        "special_teams_ratings"
    ),
    "mlb": "datetime",
    "nba": ("LEAGUE_CONSTANTS LeagueConstants adjust_efficiency datetime get_constants predict_margin predict_total"),
    "nfl": "clear_cache get_config predict_margin predict_total reset_config update_config",
    "nhl": ("LEAGUE_CONSTANTS LeagueConstants as_of_ratings_split datetime get_constants predict_margin predict_total"),
    "pwhl": "LEAGUE_CONSTANTS LeagueConstants as_of_ratings_split",
    "wbb": "datetime",
}


def _pins():
    return {
        alias.name: node.module
        for block in _TREE.body
        if isinstance(block, ast.If) and isinstance(block.test, ast.Name) and block.test.id == "_TYPE_CHECKING"
        for node in block.body
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
    }


def _discovery_drift(sdv):
    """Discovery visits all provider namespaces. Root bindings must stay intact."""
    cold = {name: obj for name, obj in vars(sdv).items() if not name.startswith("_")}
    sdv.list_functions()
    warm = {name: obj for name, obj in vars(sdv).items() if not name.startswith("_")}

    def origin(snapshot, name):
        if name not in snapshot:
            return "<absent>"
        obj = snapshot[name]
        return getattr(obj, "__module__", getattr(obj, "__name__", type(obj).__name__))

    return {
        name: [origin(cold, name), origin(warm, name)]
        for name in sorted(cold.keys() | warm.keys())
        if name not in cold or name not in warm or cold[name] is not warm[name]
    }


def _startup_exports():
    import sportsdataverse as sdv

    if Path(sdv.__file__).resolve() != (_ROOT / _INIT).resolve():
        raise RuntimeError(f"Unexpected package location: {sdv.__file__}")
    bindings = defaultdict(dict)
    for node in _TREE.body:
        if not isinstance(node, ast.ImportFrom) or not node.module.startswith("sportsdataverse."):
            continue
        module = sys.modules[node.module]
        if node.names[0].name == "*":
            names = getattr(module, "__all__", [n for n in vars(module) if not n.startswith("_")])
        else:
            names = [alias.name for alias in node.names if not alias.asname or alias.asname == alias.name]
        for name in names:
            bindings[name][node.module.removeprefix("sportsdataverse.")] = getattr(module, name)
    bindings["cache"]["root"] = sys.modules["sportsdataverse.cache"]
    conflicts = {name: owners for name, owners in bindings.items() if len(set(map(id, owners.values()))) > 1}
    return {
        "providers": {name: " ".join(owners) for name, owners in conflicts.items()},
        "unbound": {name: list(owners) for name, owners in bindings.items() if name not in vars(sdv)},
        "wrong_winners": [
            name for name, owners in conflicts.items() if vars(sdv)[name] is not owners[next(reversed(owners))]
        ],
        "wrong_pins": [
            name for name, module in _pins().items() if vars(sdv)[name] is not getattr(sys.modules[module], name)
        ],
        "discovery_drift": _discovery_drift(sdv),
    }


@pytest.fixture(scope="module")
def startup_exports():
    # Importing provider subpackages later adds attributes to their parent modules.
    # Inspect the initial wildcard exports before the pytest worker can change them.
    result = subprocess.run(
        [sys.executable, "-m", "tests.contracts.test_root_exports"],
        cwd=_ROOT,
        text=True,
        capture_output=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_annotation_modernization_preserves_runtime_typing_exports():
    """The wildcard surface and the predictor's runtime alias are visible to callers."""
    import typing

    import sportsdataverse as sdv
    from sportsdataverse.wexp.backtest import WeekPredictor

    assert sdv.Union is typing.Union
    _, result = typing.get_args(WeekPredictor)
    assert typing.get_origin(result) is typing.get_origin(typing.Union[int, str])


def test_conflicting_root_exports_and_winners(startup_exports):
    assert startup_exports["providers"] == {
        name: providers for providers, names in _COLLISIONS.items() for name in names.split()
    }
    assert startup_exports["wrong_winners"] == []


def test_root_bindings_before_and_after_discovery(startup_exports):
    # The PFF facade loads these children after the NFL wildcard import. They
    # are available under nfl, but were never copied into the root namespace.
    assert startup_exports["unbound"] == {
        f"pff_{suffix}": ["nfl"] for suffix in ("api", "api_runtime", "core", "league", "parsers", "runtime")
    }
    assert startup_exports["discovery_drift"] == {}


def test_type_only_imports_match_the_runtime_winners(startup_exports):
    pins = _pins()
    expected = {name for names in _DIAGNOSTICS.values() for name in names.split()}
    # These five also need their winning type even when the losing signature is assignable.
    expected.update({"calculate_epa", "calculate_wpa", "win_prob_from_margin", "score_shot_xpoints", "shooter_talent"})
    # PWHL builds its export list dynamically. The root readers must have the league overloads.
    expected.update(
        {
            "pwhl_game_info",
            "pwhl_leaders",
            "pwhl_pbp",
            "pwhl_player_game_log",
            "pwhl_player_info",
            "pwhl_player_search",
            "pwhl_player_stats",
            "pwhl_playoff_bracket",
            "pwhl_schedule",
            "pwhl_scorebar",
            "pwhl_season_id",
            "pwhl_standings",
            "pwhl_stats",
            "pwhl_streaks",
            "pwhl_team_roster",
            "pwhl_teams",
            "pwhl_transactions",
        }
    )
    assert set(pins) == expected
    assert startup_exports["wrong_pins"] == []
    assert [line for line in _SOURCE.splitlines() if "type: ignore" in line] == [
        f"from sportsdataverse.{league} import *{_IGNORE}" for league in _DIAGNOSTICS
    ]


@pytest.mark.skipif(os.getenv("SDV_CHECK_ROOT_TYPES") != "1", reason="opt-in full mypy diagnostic audit")
def test_mypy_reports_only_the_known_collisions_and_keeps_winning_types(tmp_path):
    # Preserve line numbers. A shadow file shows exactly what each ignore
    # masks without rewriting the checkout or changing the gate.
    source = _SOURCE.replace(_IGNORE, "")
    pins = _pins()
    probes = [
        f"    from {module} import {name} as _winner_{name}\n    reveal_type({name})\n    reveal_type(_winner_{name})"
        for name, module in pins.items()
    ]
    shadow = tmp_path / "__init__.py"
    shadow.write_text(source + "\nif _TYPE_CHECKING:\n" + "\n".join(probes) + "\n", encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "mypy", "--no-color-output", "--no-pretty", "--shadow-file", _INIT, shadow],
        cwd=_ROOT,
        text=True,
        capture_output=True,
        timeout=180,
    )
    assert result.returncode == 1, result.stderr
    errors = [line for line in result.stdout.splitlines() if ": error:" in line]
    actual = []
    for error in errors:
        match = re.fullmatch(r'.*__init__\.py:(\d+): error: Incompatible import of "(\w+)" .* \[assignment\]', error)
        assert match, error
        actual.append((source.splitlines()[int(match[1]) - 1], match[2]))
    assert sorted(actual) == sorted(
        (f"from sportsdataverse.{league} import *", name)
        for league, names in _DIAGNOSTICS.items()
        for name in names.split()
    )
    revealed = re.findall(r'note: Revealed type is "(.*)"', result.stdout)
    assert len(revealed) == 2 * len(pins)
    for name, actual_type, owner_type in zip(pins, revealed[::2], revealed[1::2]):
        assert actual_type == owner_type != "Any", name


if __name__ == "__main__":
    print(json.dumps(_startup_exports()))
