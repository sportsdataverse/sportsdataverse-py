"""Professional sumo: wrestlers, tournaments, banzuke, bouts and winning techniques from Sumo-API."""

from __future__ import annotations

# generate.py renders sumo.py but never edits this file.
from sportsdataverse.sumo import sumo, sumo_parsers
from sportsdataverse.sumo.sumo import *
from sportsdataverse.sumo.sumo_parsers import *

# The generated module has the package's own name: a star import from here must not put it in the package's place.
__all__ = [*sumo.__all__, *sumo_parsers.__all__]
