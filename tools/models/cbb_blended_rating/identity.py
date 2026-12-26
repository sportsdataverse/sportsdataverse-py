"""Who was on the floor: the package's name links, plus an id for the names still left out.

The links are ``sportsdataverse.mbb.link_floor_names``. Whoever is still unlinked keeps his possessions under a name
id (:func:`name_id`): the same name on the same team is the same player for that season, he just can't be linked to
other seasons.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_floor_names import SLOTS, floor_games, link_floor_names

__all__ = ["SLOTS", "floor_games", "link_floor_names", "name_id"]


def name_id(season: int, team: pl.Expr, key: pl.Expr) -> pl.Expr:
    """The id of a player no roster entry was found for: his name on his team in one season."""
    return pl.format("name:{}:{}:{}", pl.lit(season), team, key)
