from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse import _espn_teams


# Preserve the original star imports without exporting pandas.
__all__ = ["annotations", "espn_wbb_teams", "pl"]


@_espn_teams.cache_clear_shim
def espn_wbb_teams(
    groups: int | str | None = None, return_as_pandas: bool = False, **kwargs: object
) -> pl.DataFrame | pd.DataFrame:
    """espn_wbb_teams - look up the women's college basketball teams

    Args:
        groups (int): Used to define different divisions. 50 is Division I, 51 is Division II/Division III.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.
        **kwargs: Additional download options such as headers and timeout.

    Returns:
        pl.DataFrame | pd.DataFrame: One row per team for the women's college basketball teams, with the columns in the
        returns table. A payload without teams returns a zero-row frame with those columns. The
        result is not cached: every call fetches (through the package's opt-in TTL response
        cache, ``sportsdataverse.cache``, when it is on).

    Raises:
        ValueError: ESPN rejected the request with HTTP 400 or 422.
        NoDataError: ESPN answered 404 for the teams resource.
        AssetFetchError: the fetch failed (403, 429, 5xx, a dropped connection); never returned
            as an empty frame.

    Example:
        Default groups (D1 = ``50``)::

            from sportsdataverse.wbb import espn_wbb_teams
            teams = espn_wbb_teams()
            print(teams.shape)
            print(teams.columns[:8])

        Walk every team-id (handy for batched scrapes)::

            team_ids = teams["team_id"].to_list()
            print(len(team_ids), "D1 teams")

        Pandas round-trip + Division II/III::

            d2_d3 = espn_wbb_teams(groups=51, return_as_pandas=True)
            d2_d3.head()

        See Also:
            * `wehoop`_ - R sister package
            * `cfbfastR`_ - companion R package for college football
            * `ESPN`_ - data origin

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _ESPN: https://www.espn.com

    """
    url = "https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/teams"
    params = {"groups": groups if groups is not None else "50", "limit": 1000}
    return _espn_teams.teams_frame(url, params, return_as_pandas, **kwargs)
