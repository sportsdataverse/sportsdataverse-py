from __future__ import annotations

from sportsdataverse.mlb.mlb_api import *
from sportsdataverse.mlb.mlb_api_extra import *
from sportsdataverse.mlb.mlb_api_parsers import (
    MLB_API_ENDPOINT_PARSERS,
    parse_mlb_api_draft,
    parse_mlb_api_game_content,
    parse_mlb_api_game_context_metrics,
    parse_mlb_api_list,
    parse_mlb_api_meta,
    parse_mlb_api_officials,
    parse_mlb_api_pbp,
    parse_mlb_api_person_stats,
    parse_mlb_api_pitches,
    parse_mlb_api_runners,
    parse_mlb_api_schedule,
    parse_mlb_api_standings,
    parse_mlb_api_team_roster,
    parse_mlb_api_teams,
    parser_for_mlb_api,
)
from sportsdataverse.mlb.mlb_baserunning import advancement_opportunities, mlb_baserunning_value
from sportsdataverse.mlb.mlb_batter_projection import mlb_batter_projection
from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_blocking, mlb_catcher_throwing
from sportsdataverse.mlb.mlb_catcher_framing import called_strike_prob_grid, mlb_catcher_framing
from sportsdataverse.mlb.mlb_espn_ext import *
from sportsdataverse.mlb.mlb_espn_parsed import *
from sportsdataverse.mlb.mlb_espn_season_tables import *
from sportsdataverse.mlb.mlb_expected_home_runs import mlb_expected_home_runs
from sportsdataverse.mlb.mlb_expected_stats import mlb_expected_stats
from sportsdataverse.mlb.mlb_fielding_oaa import bip_trajectory_features, catch_prob_surface, mlb_fielding_oaa
from sportsdataverse.mlb.mlb_fox_ext import *
from sportsdataverse.mlb.mlb_game_details import *
from sportsdataverse.mlb.mlb_game_rosters import *
from sportsdataverse.mlb.mlb_loaders import *
from sportsdataverse.mlb.mlb_loaders_extra import *
from sportsdataverse.mlb.mlb_pbp import *
from sportsdataverse.mlb.mlb_people_register import (
    load_mlb_chadwick_countries,
    load_mlb_chadwick_links,
    load_mlb_chadwick_names,
    load_mlb_chadwick_register,
    mlb_playerid_lookup,
    mlb_playerid_reverse_lookup,
)
from sportsdataverse.mlb.mlb_retrosheet import *
from sportsdataverse.mlb.mlb_retrosheet_elo import *
from sportsdataverse.mlb.mlb_retrosheet_expectancy import *
from sportsdataverse.mlb.mlb_retrosheet_files import *
from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
from sportsdataverse.mlb.mlb_pitch_classify import mlb_pitch_classify
from sportsdataverse.mlb.mlb_pitch_era import mlb_pitch_era, siera_like, x_era
from sportsdataverse.mlb.mlb_pitch_fatigue import mlb_times_through_order, tto_penalty_table
from sportsdataverse.mlb.mlb_pitch_features import add_sequence_features, pitch_features
from sportsdataverse.mlb.mlb_pitch_injury import mlb_injury_risk, pitcher_appearance_trends
from sportsdataverse.mlb.mlb_pitch_sequencing import mlb_pitch_tunneling, mlb_sequence_run_value
from sportsdataverse.mlb.mlb_player_stats import *
from sportsdataverse.mlb.mlb_player_value import (
    mlb_event_run_values,
    mlb_park_run_factors,
    mlb_player_value,
    mlb_player_value_parts,
    mlb_runs_per_win,
    retrosheet_fielding_time,
)
from sportsdataverse.mlb.mlb_prop_projection import mlb_prop_strikeouts, mlb_prop_team_runs, mlb_props, prop_over_prob
from sportsdataverse.mlb.mlb_run_expectancy import (
    MLB_PA_EVENT_MAP,
    MLB_PA_OUTCOMES,
    mlb_base_out_transitions,
    mlb_markov_run_expectancy,
    mlb_run_expectancy_matrix,
    pbp_base_out_states,
    run_value,
)
from sportsdataverse.mlb.mlb_run_values import (
    RUN_VALUES,
    as_of_split,
    count_strike_run_value,
    event_run_value,
    mae,
    pearson_corr,
    spearman_corr,
)
from sportsdataverse.mlb.mlb_schedule import *
from sportsdataverse.mlb.mlb_statcast import *
from sportsdataverse.mlb.mlb_statcast_extra import (
    mlb_statcast_player,
    mlb_statcast_search,
    mlb_statcast_search_minors,
    mlb_statcast_search_wbc,
)
from sportsdataverse.mlb.mlb_statcast_parsers import (
    parse_mlb_statcast_gamefeed,
    parse_mlb_statcast_html_leaderboard,
    parse_mlb_statcast_leaderboard,
    parse_mlb_statcast_player,
    parse_mlb_statcast_schedule,
    parse_mlb_statcast_search,
)
from sportsdataverse.mlb.mlb_stolen_base import (
    mlb_stolen_base_value,
    predict_sb_success,
    sb_attempts_from_pitches,
    sb_attempts_from_statsapi,
    sb_success_surface,
)
from sportsdataverse.mlb.mlb_stuff_plus import mlb_stuff_plus
from sportsdataverse.mlb.mlb_swing_decision import mlb_swing_decision
from sportsdataverse.mlb.mlb_team_projection import (
    mlb_pythagenpat,
    mlb_pythagenpat_table,
    mlb_team_elo,
    mlb_team_projection,
)
from sportsdataverse.mlb.mlb_teams import *
from sportsdataverse.mlb.mlb_umpire_zone import fit_zone_model, mlb_umpire_bias, mlb_umpire_called_strike_prob
from sportsdataverse.mlb.mlb_win_expectancy import (
    build_we_table,
    leverage_index,
    mlb_win_expectancy,
    mlb_win_probability_added,
)

# Re-export MLB Stats API wrappers that share a name with a submodule
# (mlb_pbp, mlb_schedule, mlb_teams). The submodule imports above set the package
# attribute to the module object; re-importing the functions here restores
# them as callable names in the sportsdataverse.mlb namespace, whatever order
# the submodules happen to load in. The names are public, so the attribute is
# the function: `import sportsdataverse.mlb.mlb_schedule as m` binds the
# function too. Reach the ESPN modules with `from sportsdataverse.mlb.mlb_schedule
# import ...` or importlib.import_module("sportsdataverse.mlb.mlb_schedule"),
# which read sys.modules (tests/mlb/test_mlb_namespace_binding.py pins this).
from sportsdataverse.mlb.mlb_api import mlb_pbp
from sportsdataverse.mlb.mlb_api_extra import mlb_schedule, mlb_teams
from sportsdataverse.mlb.mlb_game_story import mlb_game_story
