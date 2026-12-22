from __future__ import annotations

from sportsdataverse.mma.mma_espn_ext import *
from sportsdataverse.mma.mma_espn_parsers import (
    parse_mma_bouts,
    parse_mma_fights,
    parse_mma_record,
    parse_mma_scoreboard,
    parse_mma_scorecard,
)

# The league's own feed (runtime only): generated wrappers + their parsers.
from sportsdataverse.mma.ufc import *
from sportsdataverse.mma.ufc_parsers import *
