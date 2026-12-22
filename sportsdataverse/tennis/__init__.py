from __future__ import annotations

from sportsdataverse.tennis.tennis_espn_ext import *
from sportsdataverse.tennis.tennis_espn_parsers import (
    parse_tennis_competitors,
    parse_tennis_event,
    parse_tennis_eventlog,
    parse_tennis_matches,
    parse_tennis_rankings,
    parse_tennis_roster,
    parse_tennis_scoreboard,
    parse_tennis_tournament_season,
    parse_tennis_tourschedule,
    parse_tennis_week_ranking,
)

# WTA API (runtime only): generated wrappers + their parsers.
from sportsdataverse.tennis.wta import *
from sportsdataverse.tennis.wta_parsers import *
