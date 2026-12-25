from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse import _espn_teams


# Preserve the original star imports without exporting pandas.
__all__ = ["annotations", "espn_mlb_teams", "pl"]


@_espn_teams.cache_clear_shim
def espn_mlb_teams(return_as_pandas: bool = False, **kwargs: object) -> pl.DataFrame | pd.DataFrame:
    """espn_mlb_teams - look up MLB teams from ESPN's Site v2 API.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe.
            If False (default), returns a polars dataframe.
        **kwargs: Additional download options such as headers and timeout.

    Returns:
        pl.DataFrame | pd.DataFrame: One row per team for the MLB teams, with the columns in the
        returns table. A payload without teams returns a zero-row frame with those columns. The
        result is not cached: every call fetches (through the package's opt-in TTL response
        cache, ``sportsdataverse.cache``, when it is on).

    Raises:
        ValueError: ESPN rejected the request with HTTP 400 or 422.
        NoDataError: ESPN answered 404 for the teams resource.
        AssetFetchError: the fetch failed (403, 429, 5xx, a dropped connection); never returned
            as an empty frame.

    Example:
        Pull the full MLB team directory::

            from sportsdataverse.mlb import espn_mlb_teams
            teams = espn_mlb_teams()
            print(teams.shape)
            teams.select(["team_id", "team_abbreviation", "team_display_name"]).head()

        Find Los Angeles Dodgers (team_id 19)::

            import polars as pl
            teams.filter(pl.col("team_id") == 19).to_dicts()

        Pandas round-trip::

            teams_pd = espn_mlb_teams(return_as_pandas=True)
            teams_pd[["team_id", "team_abbreviation", "team_display_name"]].head()

    See Also:
        * :func:`espn_mlb_game_rosters` for the players listed for one game.
    """
    url = "https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/teams"
    params = {"limit": 1000}
    return _espn_teams.teams_frame(url, params, return_as_pandas, **kwargs)
