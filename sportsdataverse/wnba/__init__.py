from __future__ import annotations

from sportsdataverse.wnba.wnba_crosswalk import *
from sportsdataverse.wnba.wnba_draft import *
from sportsdataverse.wnba.wnba_espn_ext import *
from sportsdataverse.wnba.wnba_fox_ext import *
from sportsdataverse.wnba.wnba_game_officials import *
from sportsdataverse.wnba.wnba_officiating import *
from sportsdataverse.wnba.wnba_live import *
from sportsdataverse.wnba.wnba_player_core import *
from sportsdataverse.wnba.wnba_game_rosters import *
from sportsdataverse.wnba.wnba_loaders import *
from sportsdataverse.wnba.wnba_loaders_extra import *
from sportsdataverse.wnba.wnba_pbp import *
from sportsdataverse.wnba.wnba_play_by_play import *
from sportsdataverse.wnba.wnba_player_box import *
from sportsdataverse.wnba.wnba_player_stats import *
from sportsdataverse.wnba.wnba_schedule import *
from sportsdataverse.wnba.wnba_season_producers import *
from sportsdataverse.wnba.wnba_standings import *
from sportsdataverse.wnba.wnba_team_box import *
from sportsdataverse.wnba.wnba_team_roster import *
from sportsdataverse.wnba.wnba_team_stats import *
from sportsdataverse.wnba.wnba_teams import *

# Re-export espn_wnba_draft from the hand-written module *after*
# wnba_espn_ext so the richer wrapper wins. The factory's generic
# espn_<league>_draft (from the retired runtime factory's _site_v2_draft) doesn't
# know about WNBA's ?season=YYYY query string, forwards `season=` straight
# to download() where it raises TypeError, and returns the raw Dict
# instead of the flattened pick-per-row DataFrame the hand-written
# wrapper produces. The alphabetical import order above puts wnba_draft
# *before* wnba_espn_ext, which is why this explicit override is needed.
from sportsdataverse.wnba.wnba_draft import espn_wnba_draft  # noqa: E402,F401
from sportsdataverse.wnba.wnba_engine import (  # noqa: F401
    wnba_enhanced_pbp,
    wnba_on_court,
    wnba_play_context,
    wnba_possessions,
    wnba_rapm_from_games,
)
from sportsdataverse.wnba.wnba_shot_value import *
from sportsdataverse.wnba.wnba_playtype_impact import *
from sportsdataverse.wnba.wnba_team_season_rates import (  # noqa: F401
    wnba_team_game_four_factors,
    wnba_team_game_possessions,
    wnba_team_season_rates,
)
from sportsdataverse.wnba.wnba_game_impact import wnba_game_lineups_used, wnba_game_player_impact  # noqa: F401
from sportsdataverse.wnba.wnba_game_stints import (  # noqa: F401
    wnba_game_on_off,
    wnba_game_player_box_splits,
    wnba_game_stints,
    wnba_game_units,
    wnba_matchup_stints,
)
from sportsdataverse.wnba.wnba_lineup_seasons import wnba_lineup_seasons  # noqa: F401
from sportsdataverse.wnba.wnba_player_on_off import wnba_player_on_off, wnba_player_wowy  # noqa: F401
from sportsdataverse.wnba.wnba_player_factor_rapm import wnba_player_factor_rapm  # noqa: F401
from sportsdataverse.wnba.wnba_game_flow import wnba_game_flow, wnba_team_season_flow  # noqa: F401
from sportsdataverse.wnba.wnba_epv import (  # noqa: F401
    wnba_epv_lineup_games,
    wnba_epv_player_games,
    wnba_epv_plays,
    wnba_epv_team_games,
)
from sportsdataverse.wnba.wnba_situational import (  # noqa: F401
    wnba_situational_lineup,
    wnba_situational_player,
    wnba_situational_team,
    wnba_situational_team_games,
)
from sportsdataverse.wnba.wnba_team_strength import wnba_team_strength  # noqa: F401
from sportsdataverse.wnba.wnba_team_luck import wnba_team_luck  # noqa: F401
from sportsdataverse.wnba.wnba_playoff_series import (  # noqa: F401
    wnba_playoff_series,
    wnba_playoff_series_players,
    wnba_playoff_series_teams,
)
from sportsdataverse.wnba.wnba_shot_zone_profiles import wnba_player_shot_zones, wnba_team_shot_zones  # noqa: F401
from sportsdataverse.wnba.wnba_play_style import wnba_play_style_features, wnba_play_styles  # noqa: F401
from sportsdataverse.wnba.wnba_player_war import wnba_player_war  # noqa: F401
from sportsdataverse.wnba.wnba_coach_seasons import wnba_coach_careers, wnba_coach_seasons  # noqa: F401
from sportsdataverse.wnba.wnba_official_seasons import wnba_official_seasons  # noqa: F401
from sportsdataverse.wnba.wnba_player_box_expected import wnba_player_game_expected_box, wnba_player_season_box_rates  # noqa: F401
from sportsdataverse.wnba.wnba_season_sim import (  # noqa: F401
    wnba_draft_lottery_odds,
    wnba_season_sim,
    wnba_season_standings,
)
from sportsdataverse.wnba.wnba_team_ratings import wnba_team_ratings  # noqa: F401
from sportsdataverse.wnba.wnba_game_predict import (  # noqa: F401
    wnba_in_game_win_prob,
    wnba_predict_games,
    wnba_predict_margin,
    wnba_predict_total,
    wnba_win_prob_from_margin,
)
from sportsdataverse.wnba.wnba_win_prob import build_wnba_season_wp  # noqa: F401
from sportsdataverse.wnba.wnba_clutch import wnba_team_clutch  # noqa: F401
from sportsdataverse.wnba.wnba_player_props import wnba_player_props  # noqa: F401
from sportsdataverse.wnba.wnba_aging_curve import wnba_aging_curve, wnba_career_trajectory  # noqa: F401
from sportsdataverse.wnba.wnba_availability import wnba_availability  # noqa: F401
from sportsdataverse.wnba.wnba_draft_model import wnba_draft_model  # noqa: F401
from sportsdataverse.wnba.wnba_rookie_projection import wnba_rookie_projection  # noqa: F401
from sportsdataverse.wnba.wnba_tracking_value import *
