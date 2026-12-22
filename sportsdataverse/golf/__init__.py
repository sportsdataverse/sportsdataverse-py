from __future__ import annotations

from sportsdataverse.golf.golf_espn_ext import *  # noqa: F401,F403
from sportsdataverse.golf.golf_espn_parsers import parse_golf_leaderboard, parse_golf_scoreboard  # noqa: F401

# PGA TOUR GraphQL API (runtime only): generated wrappers + their parsers.
from sportsdataverse.golf.pgatour import *  # noqa: F401,F403
from sportsdataverse.golf.pgatour_parsers import *  # noqa: F401,F403

# LPGA and Epson Tour, and DP World Tour, site data (runtime only).
from sportsdataverse.golf.lpga import *  # noqa: F401,F403
from sportsdataverse.golf.lpga_parsers import *  # noqa: F401,F403
from sportsdataverse.golf.dpworld import *  # noqa: F401,F403
from sportsdataverse.golf.dpworld_parsers import *  # noqa: F401,F403

# World Amateur Golf Ranking, college events included (runtime only).
from sportsdataverse.golf.wagr import *
from sportsdataverse.golf.wagr_parsers import *

# Ladies European Tour data files (runtime only).
from sportsdataverse.golf.let import *
from sportsdataverse.golf.let_parsers import *
