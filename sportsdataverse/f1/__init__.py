"""Jolpica F1 wrappers, lap-time and season-result paging and response parsing."""

from __future__ import annotations

# Keep the same-named generated module inside this package. Only the public
# functions below are re-exported by the sportsdataverse root.
from sportsdataverse.f1 import f1, f1_extra, f1_parsers, openf1, openf1_parsers
from sportsdataverse.f1.f1 import (
    f1_circuits as f1_circuits,
    f1_constructor_standings as f1_constructor_standings,
    f1_constructors as f1_constructors,
    f1_driver as f1_driver,
    f1_driver_standings as f1_driver_standings,
    f1_drivers as f1_drivers,
    f1_laps_page as f1_laps_page,
    f1_pitstops as f1_pitstops,
    f1_qualifying as f1_qualifying,
    f1_race as f1_race,
    f1_results as f1_results,
    f1_schedule as f1_schedule,
    f1_seasons as f1_seasons,
    f1_sprint as f1_sprint,
    f1_status as f1_status,
)
from sportsdataverse.f1.f1_extra import f1_laps as f1_laps, f1_season_results as f1_season_results
from sportsdataverse.f1.f1_parsers import parse_f1_mrdata as parse_f1_mrdata
from sportsdataverse.f1.openf1 import *
from sportsdataverse.f1.openf1_parsers import *

# Preserve provider order, including the pager after the generated wrappers.
__all__ = [*f1.__all__, *f1_extra.__all__, *f1_parsers.__all__, *openf1.__all__, *openf1_parsers.__all__]
