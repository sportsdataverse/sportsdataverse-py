"""Loaders for the ESPN venue table and each league's game locations.

The table (tag ``venues``) is built by sportsdataverse/sdv-reference-data. The locations (tag ``game_locations``) are
:func:`~sportsdataverse.venues.team_game_locations` over each league's schedule, built by this repository's
``tools/build_game_locations.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

import polars as pl

from sportsdataverse._codegen_runtime import _as_season_list, _cast_ids_int64, _read_release_parquet, cli_warn
from sportsdataverse.errors import SeasonNotFoundError

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["load_espn_venues", "load_game_locations"]

_RELEASES: Final = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
_URL: Final = f"{_RELEASES}/venues/espn_venues.parquet"
_LOCATIONS_URL: Final = f"{_RELEASES}/game_locations/{{league}}_game_locations_{{season}}.parquet"

#: The leagues of :func:`load_game_locations` and the first season of each.
FIRST_SEASONS: Final[dict[str, int]] = {
    "nba": 2002,
    "wnba": 2002,
    "mbb": 2002,
    "wbb": 2012,
    "cfb": 2001,
    "nfl": 2006,
    "nhl": 2011,
    "mlb": 2001,
    "pwhl": 2024,
}

#: Columns of :func:`load_espn_venues`; ``venue_id`` is published as text and read as an integer.
VENUES_SCHEMA: dict[str, pl.DataType] = {
    "venue_id": pl.Int64(),
    "venue_name": pl.String(),
    "city": pl.String(),
    "state": pl.String(),
    "country": pl.String(),
    "latitude": pl.Float64(),
    "longitude": pl.Float64(),
    "geo_source": pl.String(),
    "wikidata_id": pl.String(),
    "elevation_m": pl.Float64(),
    "elev_source": pl.String(),
    "tz": pl.String(),
    "indoor": pl.Boolean(),
    "leagues": pl.String(),
    "first_season": pl.Int32(),
    "last_season": pl.Int32(),
    "n_games": pl.Int32(),
    "n_neutral_games": pl.Int32(),
    "notes": pl.String(),
    "nfl_stadium_id": pl.String(),
}

#: Output columns of :func:`team_game_locations`.
LOCATIONS_SCHEMA: Final[dict[str, pl.DataType]] = {
    "game_id": pl.Int64(),
    "season": pl.Int64(),
    "season_type": pl.Int64(),
    "game_date": pl.Date(),
    "start_utc": pl.Datetime("us", "UTC"),
    "team_id": pl.Int64(),
    "opponent_id": pl.Int64(),
    "is_home": pl.Boolean(),
    "neutral_site": pl.Boolean(),
    "venue_id": pl.Int64(),
    "venue_source": pl.String(),
    "home_venue_id": pl.Int64(),
    "home_venue_source": pl.String(),
    "dist_from_home_km": pl.Float64(),
    "elev_diff_m": pl.Float64(),
    "tz_shift_from_home": pl.Float64(),
    "prev_game_id": pl.Int64(),
    "rest_days": pl.Int64(),
    "b2b": pl.Boolean(),
    "travel_km": pl.Float64(),
    "tz_shift": pl.Float64(),
}


def load_espn_venues(*, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Every ESPN venue that has hosted a covered league's game, with its location, elevation and time zone.

    One row per venue that a schedule names in the NBA, WNBA, NFL, NHL, college football, or men's or women's college
    basketball. ESPN uses one ``venue_id`` across its sports, so an arena two leagues share is one row, and
    ``leagues`` lists both. ``geo_source`` says how a venue was placed: the building's own coordinates, or the center
    of its city, which can be several km away (18 km for the Smoothie King Center in New Orleans). The two seasons
    and the two game counts cover every league in ``leagues`` together. ``nfl_stadium_id`` joins the table to nflverse's
    schedules and play-by-play.

    Args:
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per ``venue_id``. If the file is not published, an empty frame and a warning.

    Example:
        Quick start::

            from sportsdataverse.venues import load_espn_venues

            venues = load_espn_venues()
            print(venues.shape)

        The highest arenas::

            venues.sort("elevation_m", descending=True).select("venue_name", "city", "elevation_m").head()
    """
    df = _read_release_parquet(_URL)
    if df is None:
        cli_warn("load_espn_venues: no published asset (returning an empty frame)")
        df = pl.DataFrame(schema=VENUES_SCHEMA)
    out = _cast_ids_int64(df, ["venue_id"])
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def load_game_locations(
    league: str, seasons: int | list[int], *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Where each team played each game: site, distance and elevation against home, rest and travel.

    One row per team and game, regular season and postseason: what
    :func:`~sportsdataverse.venues.team_game_locations` returns for the league's whole schedule, with no schedule to
    load first. The season being played is rebuilt daily and includes the games still to come.

    Ids are those of the league's schedule: ESPN's, except the NHL's own game and team ids and MLB's and the PWHL's own
    game, team and venue ids. Every other ``venue_id`` is a row of :func:`load_espn_venues`. Three things to know:

    * ESPN's older schedules name few venues. A game without one is placed at the host's home
      (``venue_source == "home_venue"``), and a team whose season names too few gets its home from its nearest season
      that does (``home_venue_source == "override"``).
    * ``neutral_site`` also covers the 2020 NBA, WNBA and NHL bubbles, MLB games in neither club's park, the PWHL's
      Takeover Tour, and a few outdoor NHL games whose stadium ESPN does not name, which have no distance.
    * NFL games abroad before 2014 are not marked neutral, but the site and the distance are right.

    Args:
        league: ``"nba"``, ``"wnba"``, ``"mbb"``, ``"wbb"``, ``"cfb"``, ``"nfl"``, ``"nhl"``, ``"mlb"`` or ``"pwhl"``.
        seasons: One season or several, numbered as the league's schedule numbers them (2025 is the NBA's 2024-25 and
            the NFL's 2025-26). Repeated seasons are read once in request order. The first is 2001
            for ``"cfb"`` and ``"mlb"``, 2002 for ``"nba"``, ``"wnba"`` and
            ``"mbb"``, 2006 for ``"nfl"``, 2011 for ``"nhl"``, 2012 for ``"wbb"`` and 2024 for ``"pwhl"``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: One row per ``game_id`` and ``team_id``. A season that is not published is skipped with a warning.

    Raises:
        ValueError: If the league is not one of the nine.
        SeasonNotFoundError: If a season is before the league's first.

    Example:
        Quick start::

            from sportsdataverse.venues import load_game_locations

            games = load_game_locations("nba", 2025)
            print(games.shape)

        The most traveled teams::

            games.group_by("team_id").agg(pl.col("travel_km").sum()).sort("travel_km", descending=True).head()
    """
    if league not in FIRST_SEASONS:
        raise ValueError(f"league must be one of {', '.join(FIRST_SEASONS)}, not {league!r}")
    wanted = dict.fromkeys(_as_season_list(seasons))
    early = [s for s in wanted if s < FIRST_SEASONS[league]]
    if early:
        raise SeasonNotFoundError(f"{league} game locations start in {FIRST_SEASONS[league]}; asked for {early}")
    frames = [pl.DataFrame(schema=LOCATIONS_SCHEMA)]
    for season in wanted:
        df = _read_release_parquet(_LOCATIONS_URL.format(league=league, season=season))
        if df is None:
            cli_warn(f"load_game_locations: no published asset for {league} {season} (skipping)")
            continue
        frames.append(df.select(pl.col(c).cast(t) for c, t in LOCATIONS_SCHEMA.items()))
    out = pl.concat(frames)
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
