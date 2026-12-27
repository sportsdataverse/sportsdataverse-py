"""Athletes Unlimited Softball League wrappers over the tables of the league's own site (flat-API family ``ausl``).

Runtime only: each function reads one page of theausl.com when you call it.
"""

from __future__ import annotations

from sportsdataverse.baseball.ausl import ausl as _api
from sportsdataverse.baseball.ausl import ausl_parsers as _parsers
from sportsdataverse.baseball.ausl.ausl import *
from sportsdataverse.baseball.ausl.ausl_parsers import *

__all__ = [*_api.__all__, *_parsers.__all__]
