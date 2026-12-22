"""Build STADIUM_ID_ALTITUDE and STADIUM_ALTITUDE from the venue table (network required).

Every nflverse game 2010 on is matched to the ESPN venue it was played at (nflverse schedule ``espn`` id ->
``load_game_locations`` -> ``load_espn_venues``), and each nflverse ``stadium_id`` takes the elevation of the venue
most of its games were played at. nflverse keeps the home club's own ``stadium_id`` on seven 2025-26 games abroad, so
those kicks read the club's own stadium.

``STADIUM_ALTITUDE`` is the same number for each club's stadium in its latest season, the fallback when a play has no
``stadium_id`` or one that is not in the table.

Paste the printed dicts into ``nfl_scheme_constants``.

Usage::

    uv run python tools/models/nfl_scheme/build_stadium_altitude.py
"""

import polars as pl

from sportsdataverse.nfl import load_nfl_schedule
from sportsdataverse.venues import load_espn_venues, load_game_locations

SEASONS = list(range(2010, 2027))
FEET_PER_M = 1 / 0.3048


def stadium_altitudes() -> tuple[dict[str, float], dict[str, float]]:
    """Return ``(feet by nflverse stadium_id, feet by home team)``."""
    games = load_nfl_schedule(SEASONS).select(
        "season", "home_team", "stadium_id", "location", pl.col("espn").cast(pl.Int64, strict=False).alias("game_id")
    )
    sites = load_game_locations("nfl", SEASONS).filter(pl.col("is_home") == True).select("game_id", "venue_id")
    feet = load_espn_venues().select("venue_id", (pl.col("elevation_m") * FEET_PER_M).round(0).alias("feet"))
    placed = (
        games.join(sites, on="game_id", how="inner")
        .join(feet, on="venue_id", how="inner")
        .drop_nulls(["stadium_id", "feet"])
    )
    by_id = (
        placed.group_by("stadium_id", "feet")
        .len()
        .sort("stadium_id", "len", "feet", descending=[False, True, False])
        .unique("stadium_id", keep="first", maintain_order=True)
    )
    ids = dict(by_id.select("stadium_id", "feet").iter_rows())
    home = (
        placed.filter(pl.col("location") == "Home")
        .group_by("home_team", "season", "stadium_id")
        .len()
        .sort("home_team", "season", "len", descending=[False, True, True])
        .unique("home_team", keep="first", maintain_order=True)
    )
    teams = {team: ids[sid] for team, sid in home.select("home_team", "stadium_id").iter_rows()}
    return ids, teams


if __name__ == "__main__":
    ids, teams = stadium_altitudes()
    print("STADIUM_ID_ALTITUDE", ids)
    print("STADIUM_ALTITUDE", teams)
