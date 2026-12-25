from __future__ import annotations

from sportsdataverse.cfb.cfb_espn_ext import *
from sportsdataverse.cfb.cfb_fox_ext import *
from sportsdataverse.cfb.cfb_game_rosters import *
from sportsdataverse.cfb.cfb_loaders import *
from sportsdataverse.cfb.cfb_loaders import load_cfb_game_rosters as load_cfb_game_rosters
from sportsdataverse.cfb.cfb_loaders import load_cfb_schedule as load_cfb_schedule
from sportsdataverse.cfb.cfb_loaders import load_cfb_schedule_crosswalk as load_cfb_schedule_crosswalk
from sportsdataverse.cfb.cfb_loaders_extra import *
from sportsdataverse.cfb.cfb_pbp import *
from sportsdataverse.cfb.cfb_ncaa_pbp import *
from sportsdataverse.cfb.cfb_ncaa_box import *
from sportsdataverse.cfb.cfb_ncaa_defense import *
from sportsdataverse.cfb.cfb_ncaa_cfbfastr import *
from sportsdataverse.cfb.cfb_ncaa_ep_wp import *
from sportsdataverse.cfb.cfb_clean import *
from sportsdataverse.cfb.cfb_season_stats import *
from sportsdataverse.cfb.cfb_adjusted_epa import *
from sportsdataverse.cfb.cfb_adjusted_breakdowns import *
from sportsdataverse.cfb.cfb_special_teams_phase import *
from sportsdataverse.cfb.model_calculators import *
from sportsdataverse.cfb.cfb_drive_summary import *
from sportsdataverse.cfb.cfb_situational_stats import *
from sportsdataverse.cfb.cfb_box_invariants import *
from sportsdataverse.cfb.cfb_advanced_stats import *
from sportsdataverse.cfb.cfb_field_position import *
from sportsdataverse.cfb.cfb_tempo import *
from sportsdataverse.cfb.cfb_fourth_down import *
from sportsdataverse.cfb.cfb_two_point import *
from sportsdataverse.cfb.cfb_pbp_fox import *
from sportsdataverse.cfb.cfb_play_participants import *
from sportsdataverse.cfb.cfb_play_types import *
from sportsdataverse.cfb.cfb_player_stats import *
from sportsdataverse.cfb.cfb_player_havoc import *
from sportsdataverse.cfb.cfb_player_war import cfb_player_war
from sportsdataverse.cfb.cfb_game_story import *
from sportsdataverse.cfb.cfb_game_excitement import *
from sportsdataverse.cfb.cfb_ratings import *
from sportsdataverse.cfb.cfb_game_predict import *
from sportsdataverse.cfb.cfb_hierarchical import *
from sportsdataverse.cfb.cfb_draft_projection import *
from sportsdataverse.cfb.cfb_recruiting_projection import *
from sportsdataverse.cfb.cfb_resume import *
from sportsdataverse.cfb.cfb_returning_production import *
from sportsdataverse.cfb.cfb_transfer_impact import *
from sportsdataverse.cfb.cfb_yards_projection import *
from sportsdataverse.cfb.cfb_roster_talent import *
from sportsdataverse.cfb.cfb_season_odds import *
from sportsdataverse.cfb.cfb_schedule import *
from sportsdataverse.cfb.cfb_simulations import *
from sportsdataverse.cfb.cfb_standings import *
from sportsdataverse.cfb.cfb_teams import *
from sportsdataverse.cfb.cfb_yahoo_ext import *
from sportsdataverse.cfb.on3 import *
from sportsdataverse.cfb.on3_parsers import *
from sportsdataverse.cfb.on3_rankings import *  # deprecated rankings shim (owns the 4 legacy names)
from sportsdataverse.cfb.sports247 import *
from sportsdataverse.cfb.sports247_parsers import *
from sportsdataverse.cfb.sports247_site_pages import *
from sportsdataverse.cfb.sports247_site_pages_parsers import *

# Cross-provider crosswalks depend on the provider modules above, so import last.
from sportsdataverse.cfb.cfb_crosswalk import *
