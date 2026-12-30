"""sportsdataverse.pwhl -- PWHL data loaders."""

from __future__ import annotations

from sportsdataverse.pwhl.pwhl_api import *  # noqa: F401,F403
from sportsdataverse.pwhl.pwhl_espn_ext import *
from sportsdataverse.pwhl.pwhl_analytics import pwhl_game_corsi, pwhl_game_shifts, pwhl_player_toi
from sportsdataverse.pwhl.pwhl_loaders import *
from sportsdataverse.pwhl.pwhl_loaders_extra import *
from sportsdataverse.pwhl.pwhl_player_impact import (
    pwhl_arena_adjusted_shots,
    pwhl_goalie_games,
    pwhl_goalie_gsax,
    pwhl_line_games,
    pwhl_shooting_talent,
    pwhl_shot_shift_context,
    pwhl_shot_value,
    pwhl_skater_games,
    pwhl_skater_rapm,
    pwhl_skater_war,
    pwhl_special_teams_value,
    pwhl_team_games,
    pwhl_unit_ratings,
    pwhl_xg,
)
from sportsdataverse.pwhl.pwhl_prediction_constants import (
    LEAGUE_CONSTANTS,
    LeagueConstants,
    as_of_ratings_split,
    brier_score,
    calibration_table,
    log_loss_score,
    mae,
    spearman_corr,
)

# Keep the zero-argument PWHL getter scoped to pwhl_prediction_constants.
# Several leagues define get_constants with incompatible signatures.
from sportsdataverse.pwhl.pwhl_team_ratings import pwhl_team_ratings
from sportsdataverse.pwhl.pwhl_market import pwhl_in_game_win_prob, pwhl_predict_games, pwhl_upcoming_predictions
from sportsdataverse.pwhl.pwhl_player_props import pwhl_game_total, pwhl_player_props
from sportsdataverse.pwhl.pwhl_game_story import pwhl_game_story

# Keep the original module attributes reachable through both namespace levels.
# The API and loader lists belong to their defining modules, including codegen.
from sportsdataverse.pwhl import (
    pwhl_analytics,
    pwhl_api,
    pwhl_espn_ext,
    pwhl_loaders,
    pwhl_loaders_extra,
    pwhl_market,
    pwhl_player_impact,
    pwhl_prediction_constants,
    pwhl_xg_proxy,
)

__all__ = [
    "annotations",  # historically included in star imports
    "pwhl_api",
    *pwhl_api.__all__,
    *pwhl_espn_ext.__all__,
    "pwhl_analytics",
    "pwhl_game_shifts",
    "pwhl_player_toi",
    "pwhl_game_corsi",
    "pwhl_loaders",
    *pwhl_loaders.__all__,
    "pwhl_loaders_extra",
    *pwhl_loaders_extra.__all__,
    "pwhl_xg_proxy",
    "pwhl_player_impact",
    "pwhl_xg",
    "pwhl_goalie_gsax",
    "pwhl_skater_rapm",
    "pwhl_unit_ratings",
    "pwhl_special_teams_value",
    "pwhl_skater_war",
    "pwhl_shot_value",
    "pwhl_shooting_talent",
    "pwhl_arena_adjusted_shots",
    "pwhl_skater_games",
    "pwhl_line_games",
    "pwhl_team_games",
    "pwhl_goalie_games",
    "pwhl_shot_shift_context",
    "pwhl_prediction_constants",
    "LEAGUE_CONSTANTS",
    "LeagueConstants",
    "as_of_ratings_split",
    "brier_score",
    "calibration_table",
    "log_loss_score",
    "mae",
    "spearman_corr",
    "pwhl_team_ratings",
    "pwhl_market",
    "pwhl_in_game_win_prob",
    "pwhl_predict_games",
    "pwhl_upcoming_predictions",
    "pwhl_player_props",
    "pwhl_game_total",
    "pwhl_game_story",
]
