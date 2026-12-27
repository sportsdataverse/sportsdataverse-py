from __future__ import annotations

from sportsdataverse.nhl.nhl_api_web import *
from sportsdataverse.nhl.nhl_api_web_extra import *
from sportsdataverse.nhl.nhl_api_web_parsers import (
    NHL_API_WEB_ENDPOINT_PARSERS,
    parse_nhl_web_boxscore,
    parse_nhl_web_club_schedule,
    parse_nhl_web_club_stats,
    parse_nhl_web_draft_picks,
    parse_nhl_web_landing,
    parse_nhl_web_leaders,
    parse_nhl_web_pbp,
    parse_nhl_web_player_game_log,
    parse_nhl_web_player_landing,
    parse_nhl_web_right_rail,
    parse_nhl_web_roster,
    parse_nhl_web_schedule,
    parse_nhl_web_score,
    parse_nhl_web_scoreboard,
    parse_nhl_web_standings,
    parse_nhl_web_standings_season,
    parser_for_nhl_api_web,
)
from sportsdataverse.nhl.nhl_edge import *
from sportsdataverse.nhl.nhl_edge_parsers import (
    EDGE_ENDPOINT_PARSERS,
    EDGE_SUBFRAME_PARSERS,
    parse_edge_detail,
    parse_edge_hardest_shots,
    parse_edge_payload,
    parse_edge_shot_location,
    parse_edge_sog_details,
    parse_edge_sog_summary,
    parse_edge_top10,
    parse_edge_zone_time,
    parser_for_edge,
)
from sportsdataverse.nhl.nhl_records_parsers import (
    parse_nhl_records,
    parser_for_nhl_records,
)
from sportsdataverse.nhl.nhl_stats_rest import *
from sportsdataverse.nhl.nhl_stats_rest_parsers import (
    NHL_STATS_REST_ENDPOINT_PARSERS,
    parse_nhl_stats_rest,
    parser_for_nhl_stats_rest,
)
from sportsdataverse.nhl.nhl_game_rosters import *
from sportsdataverse.nhl.nhl_loaders import *
from sportsdataverse.nhl.nhl_loaders_extra import *
from sportsdataverse.nhl.nhl_pbp import *
from sportsdataverse.nhl.nhl_records import *
from sportsdataverse.nhl.nhl_records_extra import *
from sportsdataverse.nhl.nhl_schedule import *
from sportsdataverse.nhl.nhl_teams import *
from sportsdataverse.nhl.nhl_espn_ext import *
from sportsdataverse.nhl.nhl_fox_ext import *
from sportsdataverse.nhl.nhl_player_stats import *

# The prediction module below owns LEAGUE_CONSTANTS and get_constants in this namespace.
from sportsdataverse.nhl.nhl_player_impact_constants import (
    NHL_TEAM_FULLNAME_TO_ABBR,
    ImpactConfig,
    booster_cache_dir,
    team_fullname_to_abbr,
    weighted_ridge,
)
from sportsdataverse.nhl.nhl_xg import *
from sportsdataverse.nhl.nhl_shot_quality import *
from sportsdataverse.nhl.nhl_shot_value import *
from sportsdataverse.nhl.nhl_arena import *
from sportsdataverse.nhl.nhl_on_ice import *
from sportsdataverse.nhl.nhl_team_goalie_games import *
from sportsdataverse.nhl.nhl_gsax import *
from sportsdataverse.nhl.nhl_rapm import *
from sportsdataverse.nhl.nhl_unit_ratings import *
from sportsdataverse.nhl.nhl_special_teams import *
from sportsdataverse.nhl.nhl_war import *
from sportsdataverse.nhl.nhl_prediction_constants import (
    LEAGUE_CONSTANTS,
    LeagueConstants,
    as_of_ratings_split,
    brier_score,
    calibration_table,
    get_constants,
    log_loss_score,
    mae,
    spearman_corr,
)
from sportsdataverse.nhl.nhl_team_ratings import (
    adjust_rate_opponent,
    nhl_team_ratings,
    nhl_team_ratings_history,
    team_game_xg_rates,
)
from sportsdataverse.nhl.nhl_market import (
    expected_goals,
    in_game_features,
    nhl_in_game_win_prob,
    nhl_predict_games,
    nhl_score_distribution,
    nhl_total_goals_distribution,
    predict_margin,
    predict_total,
    regulation_goal_means,
    win_prob_from_margin,
)
from sportsdataverse.nhl.nhl_player_props import (
    nhl_game_total,
    nhl_goalie_saves,
    nhl_player_props,
)
from sportsdataverse.nhl.nhl_edge_season import nhl_edge_season, nhl_edge_season_ids, nhl_edge_season_rows
from sportsdataverse.nhl.nhl_edge_value import nhl_edge_skating_value
from sportsdataverse.nhl.nhl_expected_assists import nhl_expected_assists
from sportsdataverse.nhl.nhl_faceoff_value import nhl_faceoff_value
from sportsdataverse.nhl.nhl_penalty_value import nhl_penalty_value
from sportsdataverse.nhl.nhl_player_projection import nhl_player_projection
from sportsdataverse.nhl.nhl_starting_goalies import nhl_projected_starters, nhl_starting_goalies
from sportsdataverse.nhl.nhl_zone_transitions import nhl_zone_transitions
from sportsdataverse.nhl.nhl_microstat_pbp import nhl_microstat_pbp, nhl_web_pbp_to_microstat
from sportsdataverse.nhl.nhl_live_pbp import nhl_game_pbp, nhl_web_pbp_to_full
from sportsdataverse.nhl.nhl_game_story import nhl_game_story
from sportsdataverse.nhl.pwhl_microstat import (
    pwhl_edge_skating_value,
    pwhl_expected_assists,
    pwhl_faceoff_value,
    pwhl_penalty_value,
    pwhl_zone_transitions,
)

# nhl_teams names both this ESPN submodule and the team-table function: importing the submodule above set the
# package attribute to the module, so the function is bound again here, last. Reach the module with
# `from sportsdataverse.nhl.nhl_teams import espn_nhl_teams`, which reads sys.modules
# (tests/test_public_function_shadowing.py pins this for every league).
from sportsdataverse.nhl.nhl_loaders_extra import nhl_teams
