from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse import _espn_teams


# Preserve the original star imports without exporting pandas.
__all__ = ["annotations", "espn_nba_teams", "pl"]


@_espn_teams.cache_clear_shim
def espn_nba_teams(return_as_pandas: bool = False, **kwargs: object) -> pl.DataFrame | pd.DataFrame:
    """espn_nba_teams - look up NBA teams

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.
        **kwargs: Additional download options such as headers and timeout.

    Returns:
        pl.DataFrame | pd.DataFrame: One row per team for the NBA teams, with the columns in the
        returns table. A payload without teams returns a zero-row frame with those columns. The
        result is not cached: every call fetches (through the package's opt-in TTL response
        cache, ``sportsdataverse.cache``, when it is on).

    Raises:
        ValueError: ESPN rejected the request with HTTP 400 or 422.
        NoDataError: ESPN answered 404 for the teams resource.
        AssetFetchError: the fetch failed (403, 429, 5xx, a dropped connection); never returned
            as an empty frame.

    Example:
        Quick start::

            from sportsdataverse.nba import espn_nba_teams
            teams = espn_nba_teams()
            print(teams.shape)

        Pandas round-trip::

            teams_pd = espn_nba_teams(return_as_pandas=True)
            teams_pd.head()

        Pipeline next step (build a team_id to abbreviation map)::

            teams = espn_nba_teams()
            abbr_map = dict(zip(teams["team_id"], teams["team_abbreviation"]))

        See Also:
            * `hoopR <https://hoopR.sportsdataverse.org>`_ -- R sister package for NBA team data
            * `nba_api <https://github.com/swar/nba_api>`_ -- Python alternative to the NBA Stats API
    """
    url = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/teams"
    params = {"limit": 1000}
    return _espn_teams.teams_frame(url, params, return_as_pandas, **kwargs)
