from __future__ import annotations

from sportsdataverse.soccer.soccer_espn_ext import *  # noqa: F401,F403

# Flat-API families homed directly at ``sportsdataverse.soccer``.
from sportsdataverse.soccer.asa import *  # noqa: F401,F403
from sportsdataverse.soccer.asa_parsers import *  # noqa: F401,F403
from sportsdataverse.soccer.fifa import *  # noqa: F401,F403
from sportsdataverse.soccer.fifa_parsers import *  # noqa: F401,F403
from sportsdataverse.soccer.football_data import *  # noqa: F401,F403
from sportsdataverse.soccer.football_data_parsers import *  # noqa: F401,F403
from sportsdataverse.soccer.fotmob import *  # noqa: F401,F403
from sportsdataverse.soccer.fotmob_parsers import *  # noqa: F401,F403
from sportsdataverse.soccer.openligadb import *  # noqa: F401,F403
from sportsdataverse.soccer.openligadb_parsers import *  # noqa: F401,F403
from sportsdataverse.soccer.uefa import *  # noqa: F401,F403
from sportsdataverse.soccer.uefa_parsers import *  # noqa: F401,F403

# Hand-written modules homed directly at ``sportsdataverse.soccer``.
from sportsdataverse.soccer.soccer_events import *  # noqa: F401,F403
from sportsdataverse.soccer.spadl import *  # noqa: F401,F403
from sportsdataverse.soccer.spadl_wyscout import *  # noqa: F401,F403
from sportsdataverse.soccer.xthreat import *  # noqa: F401,F403
from sportsdataverse.soccer.vaep import *  # noqa: F401,F403
from sportsdataverse.soccer.match_measures import *  # noqa: F401,F403
from sportsdataverse.soccer.team_xg import *  # noqa: F401,F403
from sportsdataverse.soccer.soccer_reep_crosswalk import *  # noqa: F401,F403
from sportsdataverse.soccer.soccer_transfermarkt import *  # noqa: F401,F403
from sportsdataverse.soccer.soccer_international_results import *  # noqa: F401,F403
from sportsdataverse.soccer.soccer_football_charts import *  # noqa: F401,F403
from sportsdataverse.soccer.soccer_game_story import *  # noqa: F401,F403

# Generated release loaders of ``sportsdataverse.soccer``.
from sportsdataverse.soccer.soccer_loaders import *

# Sub-league packages — imported so ``sportsdataverse.soccer.<leaf>`` is reachable
# as an attribute on this container module (0.0.65+).
from sportsdataverse.soccer import bundesliga, epl, laliga, ligamx
from sportsdataverse.soccer import ligue1, mls, nwsl, seriea
from sportsdataverse.soccer import ucl, uel, wc, wwc
