from __future__ import annotations

# A cross-sport provider home (like ``espn_fantasy``): generate.py renders champion_data.py but never edits
# this file, so the generated module and its parsers are re-exported here by hand.
from sportsdataverse.providers.champion_data.champion_data import *
from sportsdataverse.providers.champion_data.champion_data_parsers import *
