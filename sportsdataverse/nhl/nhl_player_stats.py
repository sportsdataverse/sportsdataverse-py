"""ESPN NHL athlete *season* stats scraper (core-v2).

Thin league wrapper over
:func:`sportsdataverse._common_espn_player_stats._espn_player_stats`. Returns
**one wide row** (athlete identity + season stat line as ``{category}_{stat}``
columns + ``team_*`` identity) from ESPN's core-v2 ``/athletes/{id}/statistics``
graph. For the richer web-v3 payload use
:func:`sportsdataverse.nhl.espn_nhl_player_stats_v3`.
"""

from __future__ import annotations

from typing import Any, Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse._common_espn_player_stats import _espn_player_stats

_SPORT_SLUG: str = "hockey"
_LEAGUE_SLUG: str = "nhl"


@overload
def espn_nhl_player_stats(
    athlete_id: int,
    season: int,
    *,
    season_type: str = ...,
    total: bool = ...,
    raw: Literal[True],
    return_as_pandas: bool = ...,
    **kwargs: Any,
) -> dict[str, Any]: ...
@overload
def espn_nhl_player_stats(
    athlete_id: int,
    season: int,
    *,
    season_type: str = ...,
    total: bool = ...,
    raw: Literal[False] = ...,
    return_as_pandas: Literal[True],
    **kwargs: Any,
) -> pd.DataFrame: ...
@overload
def espn_nhl_player_stats(
    athlete_id: int,
    season: int,
    *,
    season_type: str = ...,
    total: bool = ...,
    raw: Literal[False] = ...,
    return_as_pandas: Literal[False] = ...,
    **kwargs: Any,
) -> pl.DataFrame: ...
def espn_nhl_player_stats(
    athlete_id: int,
    season: int,
    *,
    season_type: str = "regular",
    total: bool = False,
    raw: bool = False,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame | dict[str, Any]:
    """Pull an NHL athlete's ESPN **season** stat line as one wide row.

    See :func:`sportsdataverse.wbb.espn_wbb_player_stats` for full
    documentation of the wide return shape, the ``{category}_{stat}`` stat
    columns (for hockey: ``offensive_*``, ``defensive_*``, ``penalties_*``,
    ...), the athlete / team metadata blocks, and the ``season_type`` /
    ``total`` parameters. For the richer multi-category web-v3 payload use
    :func:`sportsdataverse.nhl.espn_nhl_player_stats_v3`.

    Args:
        athlete_id: ESPN NHL athlete identifier (e.g. ``3895074`` for Connor
            McDavid).
        season: Season year, used in the core-v2 path.
        season_type: ``"regular"`` (type 2) or ``"postseason"`` (type 3).
        total: Forward-compat totals passthrough.
        raw: If True, returns the raw core-v2 statistics JSON dict.
        return_as_pandas: If True, returns a pandas DataFrame; else polars.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        A single-row wide DataFrame (polars by default). When ``raw=True``
        returns the raw statistics JSON ``dict``.

    Raises:
        ValueError: ``season_type`` is not ``"regular"``/``"postseason"``.
        sportsdataverse.errors.NoDataError: ESPN returned 404.
        sportsdataverse.errors.AssetFetchError: the statistics, athlete or team fetch failed (403,
            429, 5xx, a dead connection); only a 404 on the athlete or team node leaves those columns null.

    Example:
        Pull Connor McDavid's 2023 season line as a single wide row::

            from sportsdataverse.nhl import espn_nhl_player_stats
            df = espn_nhl_player_stats(athlete_id=3895074, season=2023)
            df.select(["full_name", "team_display_name", "offensive_goals"])

    See Also:
        * :func:`espn_nhl_player_stats_v3` -- comprehensive web-v3 stat payload
        * `fastRhockey <https://fastRhockey.sportsdataverse.org>`_ -- R sister package for hockey
        * `nhl-api-py <https://github.com/coreyjs/nhl-api-py>`_ -- NHL API client (Python)
    """
    # Core returns an athlete-season total. Team metadata must not expand
    # it to multiple stat lines when the athlete changes clubs.
    return _espn_player_stats(
        sport=_SPORT_SLUG,
        league=_LEAGUE_SLUG,
        athlete_id=athlete_id,
        season=season,
        season_type=season_type,
        total=total,
        raw=raw,
        return_as_pandas=return_as_pandas,
        **kwargs,
    )
