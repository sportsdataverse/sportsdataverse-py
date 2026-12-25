"""ESPN NFL per-game advanced box (``espn_nfl_adv_*``), drives, player and team box and depth charts release loaders.

Hand-written (NFL is not a generated-loader league), so a season with no asset raises ``NoDataError``.
Each reads through :data:`sportsdataverse.nfl.nfl_tag_loaders._NFL_TAG_RELEASES`; the CFB twins are the
generated ``load_cfb_adv_*`` / ``load_cfb_drives`` / ``load_cfb_player_box`` loaders.
"""

from __future__ import annotations

from typing import Literal, overload

import pandas as _pd
import polars as pl

from sportsdataverse.nfl.cache import cached_loader
from sportsdataverse.nfl.nfl_tag_loaders import _load_nfl_tag_release

__all__ = [
    "load_nfl_adv_defensive",
    "load_nfl_adv_defensive_players",
    "load_nfl_adv_drive_scripting",
    "load_nfl_adv_drives",
    "load_nfl_adv_passing",
    "load_nfl_adv_player_usage",
    "load_nfl_adv_position_group_tackles",
    "load_nfl_adv_position_group_usage",
    "load_nfl_adv_receiving",
    "load_nfl_adv_rushing",
    "load_nfl_adv_situational",
    "load_nfl_adv_specialists",
    "load_nfl_adv_st_blocks",
    "load_nfl_adv_st_kickers",
    "load_nfl_adv_st_punters",
    "load_nfl_adv_st_returners",
    "load_nfl_adv_st_team",
    "load_nfl_adv_tackles",
    "load_nfl_adv_team",
    "load_nfl_adv_team_usage",
    "load_nfl_adv_turnover",
    "load_nfl_drives",
    "load_nfl_espn_depth_charts",
    "load_nfl_player_box",
    "load_nfl_team_box",
]


@overload
def load_nfl_adv_defensive(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_defensive(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_defensive(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_defensive(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced team defense box (``espn_nfl_adv_defensive`` release).

    One row per (game, defense): the defensive section of sdv-py's NFLPlayProcess.create_box_score, which nfl-data
    runs per game over the processed plays; counts cover scrimmage plays only (no special teams, kneel-downs or
    plays typed Penalty). Published 2002-2026; 2005 included: the producer fills ESPN's text-less 2005-2008 plays
    from the NFL's GSIS feed (266 games in 2005), while 2002-2004 come from ESPN's terse early feed and carry no
    pass breakups. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_defensive
            df = load_nfl_adv_defensive(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_defensive`` -- the CFB twin
            * `espn_nfl_adv_defensive <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_defensive", seasons, return_as_pandas)


@overload
def load_nfl_adv_defensive_players(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_defensive_players(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_defensive_players(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_defensive_players(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced defensive player box (``espn_nfl_adv_defensive_players`` release).

    One row per (game, defending team, player name): per-player defensive events from sdv-py's
    football.box.build_defensive_players_box. Players are keyed by the name the play text or participants carry (no
    player id), so one player can appear under two spellings across games, and a stat column is null on every row of
    a game in which nobody recorded that stat. Published 2002-2026; 2005 included: the producer fills ESPN's
    text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005), while the 2002-2004 assets lack the
    sacks, sacks_yards, pass_breakups and forced_fumbles columns. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_defensive_players
            df = load_nfl_adv_defensive_players(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_defensive_players`` -- the CFB twin
            * `espn_nfl_adv_defensive_players <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_defensive_players>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_defensive_players", seasons, return_as_pandas)


@overload
def load_nfl_adv_drive_scripting(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_drive_scripting(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_drive_scripting(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_drive_scripting(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL per-game scripted vs non-scripted drive efficiency (``espn_nfl_adv_drive_scripting`` release).

    One row per (game, offense, script): the drive_scripting section of sdv-py's
    football.usage_box.create_usage_box, splitting each offense's drives into its first two of each half
    ("scripted") and the rest, over standing scrimmage plays (penalty-nullified snaps dropped). Published 2002-2026;
    2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005),
    while points and points_per_drive are 0 on every 2002-2004 row. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_drive_scripting
            df = load_nfl_adv_drive_scripting(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_drive_scripting`` -- the CFB twin
            * `espn_nfl_adv_drive_scripting <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drive_scripting>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_drive_scripting", seasons, return_as_pandas)


@overload
def load_nfl_adv_drives(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_drives(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_drives(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_drives(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced drive box (``espn_nfl_adv_drives`` release).

    One row per (game, offense): the drives section of sdv-py's NFLPlayProcess.create_box_score, one vote per ESPN
    drive; a drive counts under ESPN's drive team using that team's scrimmage snaps, and a drive start of 0 counts
    as missing. avg_start_ep is an NFL column the CFB twin lacks. Published 2002-2026 (2005 included: the producer
    fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); a season with no asset
    raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_drives
            df = load_nfl_adv_drives(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_drives`` -- the CFB twin
            * `espn_nfl_adv_drives <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_drives>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_drives", seasons, return_as_pandas)


@overload
def load_nfl_adv_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_passing(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_passing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced passing box (``espn_nfl_adv_passing`` release).

    Each row represents a passer for one offense in one game. Sacks count as plays. A passer with only
    sacks has zero attempts. Air yards are available on completions from 2025.

    Check each season file for ``CPOE_att`` before combining seasons. Ignore CPOE in files without
    that count. ESPN supplies air yards only on completions, so those estimates omit misses.

    In files with ``CPOE_att``, nfl-data matches attempts to native ``nfl_model_pbp`` probabilities
    when building the release. The count includes attempts with a usable probability. With at least
    70% coverage and one scored attempt, ``xComp`` is their sum and ``xCompPct`` their mean. ``CPOE``
    subtracts that mean from the observed completion fraction on those same attempts. ``CompPct``
    uses all attempts. The four model fields are null before 2006, in preseason games and in Pro Bowls.

    Published for 2002-2026. The producer fills missing ESPN play descriptions from GSIS for 2005-2008.
    ``pen_epa`` is zero in 2002-2004.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_passing
            df = load_nfl_adv_passing(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_passing`` -- the CFB twin
            * `espn_nfl_adv_passing <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_passing>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_passing", seasons, return_as_pandas)


@overload
def load_nfl_adv_player_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_player_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_player_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_player_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game player usage box (``espn_nfl_adv_player_usage`` release).

    One row per (game, offense, player): the player_usage section of sdv-py's football.usage_box.create_usage_box
    over standing scrimmage rushes and targets; the load_nfl_usage_players season table sums these rows, and the
    team_* denominators are the offense's totals in the same game. player_id is cast to Int64; position_group is
    null before 2014. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from
    the NFL's GSIS feed (266 games in 2005)); a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_player_usage
            df = load_nfl_adv_player_usage(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_player_usage`` -- the CFB twin
            * `espn_nfl_adv_player_usage <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_player_usage>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_player_usage", seasons, return_as_pandas)


@overload
def load_nfl_adv_position_group_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_position_group_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_position_group_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_position_group_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL per-game tackles by defensive position group (``espn_nfl_adv_position_group_tackles`` release).

    One row per (game, defense, position group): the tackles section summed by position group
    (position_group_tackles in sdv-py's football.usage_box.create_usage_box), from ESPN play participants, which the
    NFL feed carries from 2014. Tacklers without a position group are left out, team totals included. Published
    2014-2026; a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2014 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2014.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_position_group_tackles
            df = load_nfl_adv_position_group_tackles(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_position_group_tackles`` -- the CFB twin
            * `espn_nfl_adv_position_group_tackles <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_tackles>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_position_group_tackles", seasons, return_as_pandas)


@overload
def load_nfl_adv_position_group_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_position_group_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_position_group_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_position_group_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL per-game usage by offensive position group (``espn_nfl_adv_position_group_usage`` release).

    One row per (game, offense, position group): the player_usage counts summed by position group, the
    position_group_usage section of sdv-py's football.usage_box.create_usage_box. Groups come from ESPN play
    participants' position ids, which the NFL feed carries from 2014, so the asset starts in 2014. Team denominators
    (team_*) count every standing scrimmage play of the offense. Published 2014-2026; a season with no asset raises
    NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2014 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2014.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_position_group_usage
            df = load_nfl_adv_position_group_usage(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_position_group_usage`` -- the CFB twin
            * `espn_nfl_adv_position_group_usage <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_position_group_usage>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_position_group_usage", seasons, return_as_pandas)


@overload
def load_nfl_adv_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced receiving box (``espn_nfl_adv_receiving`` release).

    One row per (game, offense, receiver name): the receiver section of sdv-py's NFLPlayProcess.create_box_score
    over scrimmage pass plays, plus, when the team had such plays, one row per team with a null receiver_player_name
    that collects its pass plays naming no receiver (sacks, throwaways, unattributed targets). The air-yards columns
    are null before 2025. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays
    from the NFL's GSIS feed (266 games in 2005); Fum and Fum_Lost are 0 in 2002-2004); a season with no asset
    raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_receiving
            df = load_nfl_adv_receiving(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_receiving`` -- the CFB twin
            * `espn_nfl_adv_receiving <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_receiving>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_receiving", seasons, return_as_pandas)


@overload
def load_nfl_adv_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_rushing(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game advanced rushing box (``espn_nfl_adv_rushing`` release).

    One row per (game, offense, ball carrier name): the rusher section of sdv-py's NFLPlayProcess.create_box_score.
    Car, Yds, Rush_TD and YPC follow ESPN's box and nflverse, so a kneel-down is the kneeler's carry; the EPA, WPA,
    SR and fumble columns use designed scrimmage rushes only, and a sack stays a pass play. Published 2002-2026
    (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in
    2005); Fum and Fum_Lost are 0 in 2002-2004); a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_rushing
            df = load_nfl_adv_rushing(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_rushing`` -- the CFB twin
            * `espn_nfl_adv_rushing <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_rushing>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_rushing", seasons, return_as_pandas)


@overload
def load_nfl_adv_situational(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_situational(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_situational(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_situational(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game situational box (``espn_nfl_adv_situational`` release).

    One row per (game, offense): the situational section of sdv-py's NFLPlayProcess.create_box_score, splitting the
    offense's scrimmage plays (no special teams, kneel-downs or plays typed Penalty) by down, red zone, pass / rush
    and the middle eight. Success means EPA above 0, the EPA_success* columns are play counts, and a split column is
    null when the offense ran no play in that split. Published 2002-2026 (2005 included: the producer fills ESPN's
    text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); a season with no asset raises
    NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_situational
            df = load_nfl_adv_situational(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_situational`` -- the CFB twin
            * `espn_nfl_adv_situational <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_situational>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_situational", seasons, return_as_pandas)


@overload
def load_nfl_adv_specialists(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_specialists(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_specialists(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_specialists(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game kicking and punting box (``espn_nfl_adv_specialists`` release).

    One row per (game, team, player name): per-player kicking, punting and return counts from sdv-py's
    football.box.build_specialists_box, field goals and punts credited to the kicking team and returns to the
    returning team. Players are keyed by name (no player id); the load_nfl_adv_st_* tables carry id-keyed
    special-teams detail. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays
    from the NFL's GSIS feed (266 games in 2005); punts_yards is 0 in 2002-2004); a season with no asset raises
    NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_specialists
            df = load_nfl_adv_specialists(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_specialists`` -- the CFB twin
            * `espn_nfl_adv_specialists <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_specialists>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_specialists", seasons, return_as_pandas)


@overload
def load_nfl_adv_st_blocks(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_st_blocks(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_st_blocks(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_st_blocks(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL per-game punt and field-goal blocks (``espn_nfl_adv_st_blocks`` release).

    One row per (game, blocking team, player) for every named punt or field-goal block: the st_blocks section of
    sdv-py's football.usage_box.create_usage_box. A game with no named block has no row, so a season holds a few
    dozen rows. player_id is cast to Int64. Published 2005-2026 (no 2002-2004 asset); a season with no asset raises
    NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2005 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2005.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_st_blocks
            df = load_nfl_adv_st_blocks(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_st_blocks`` -- the CFB twin
            * `espn_nfl_adv_st_blocks <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_blocks>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_st_blocks", seasons, return_as_pandas)


@overload
def load_nfl_adv_st_kickers(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_st_kickers(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_st_kickers(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_st_kickers(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game kicker box (``espn_nfl_adv_st_kickers`` release).

    One row per (game, kicking team, kicker): the st_kickers section of sdv-py's football.usage_box.create_usage_box
    over the kickoffs, field goals and extra points that stood; a kicker's plays merge into one row when his id or
    name matches across them. player_id is cast to Int64. Published 2002-2026 (2005 included: the producer fills
    ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005)); 2002-2004 lack kickoff yardage,
    blocked kicks and extra points (kickoff touchbacks and returns allowed are filled), and about a quarter of their
    rows have no player_id; those carry a team abbreviation or city in player_name (e.g. "SF", "Chicago"). A season
    with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_st_kickers
            df = load_nfl_adv_st_kickers(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_st_kickers`` -- the CFB twin
            * `espn_nfl_adv_st_kickers <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_kickers>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_st_kickers", seasons, return_as_pandas)


@overload
def load_nfl_adv_st_punters(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_st_punters(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_st_punters(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_st_punters(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game punter box (``espn_nfl_adv_st_punters`` release).

    One row per (game, punting team, punter): the st_punters section of sdv-py's football.usage_box.create_usage_box
    over the punts that stood; net punting is gross yards minus return yards minus 20 per touchback. player_id is
    cast to Int64. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the
    NFL's GSIS feed (266 games in 2005)); 2002-2004 carry punt counts, returns and EPA but no punt yardage or
    outcomes, so their gross and net columns read 0 or below. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_st_punters
            df = load_nfl_adv_st_punters(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_st_punters`` -- the CFB twin
            * `espn_nfl_adv_st_punters <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_punters>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_st_punters", seasons, return_as_pandas)


@overload
def load_nfl_adv_st_returners(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_st_returners(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_st_returners(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_st_returners(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game returner box (``espn_nfl_adv_st_returners`` release).

    One row per (game, returning team, returner): the st_returners section of sdv-py's
    football.usage_box.create_usage_box; a return counts when the kick stood, was not a touchback, fair catch, out
    of bounds, onside, downed or blocked, and names a returner. player_id is cast to Int64. Published 2002-2026
    (2005 included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in
    2005)); kick_return_tds is 0 on every row of 2016 and 2019-2022 and punt_return_tds on every row of 2015-2017
    and 2020-2021, so those seasons undercount return touchdowns. A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_st_returners
            df = load_nfl_adv_st_returners(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_st_returners`` -- the CFB twin
            * `espn_nfl_adv_st_returners <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_returners>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_st_returners", seasons, return_as_pandas)


@overload
def load_nfl_adv_st_team(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_st_team(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_st_team(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_st_team(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game team special teams box (``espn_nfl_adv_st_team`` release).

    One row per (game, team): the st_team section of sdv-py's football.usage_box.create_usage_box, the team's own
    kicking, punting and returns plus the coverage and blocks against it, over special-teams plays that stood. The
    *_blocks_by pair is null on both rows of a game with no blocked punt or field goal. Published 2002-2026 (2005
    included: the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); punt
    yardage, punt touchbacks and field-goal blocks are 0 in 2002-2004); a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_st_team
            df = load_nfl_adv_st_team(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_st_team`` -- the CFB twin
            * `espn_nfl_adv_st_team <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_st_team>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_st_team", seasons, return_as_pandas)


@overload
def load_nfl_adv_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_tackles(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_tackles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game tackler box (``espn_nfl_adv_tackles`` release).

    One row per (game, defense, tackler): the tackles section of sdv-py's football.usage_box.create_usage_box, from
    ESPN play participants (tackler / assist ids), which the NFL feed carries from 2014. The build passes no game
    roster, so a tackle is credited to the play's defense even when the tackler played for the other side. player_id
    is cast to Int64. Published 2014-2026; a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2014 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``player_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2014.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_tackles
            df = load_nfl_adv_tackles(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_tackles`` -- the CFB twin
            * `espn_nfl_adv_tackles <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_tackles>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_tackles", seasons, return_as_pandas)


@overload
def load_nfl_adv_team_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_team_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_team_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_team_usage(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game team usage box (``espn_nfl_adv_team_usage`` release).

    One row per (game, offense): the team_usage section of sdv-py's football.usage_box.create_usage_box over the
    offense's standing scrimmage plays, with red-zone (20 or fewer yards to go) and scoring-opportunity (40 or
    fewer) efficiency; the load_nfl_usage_teams season table sums these rows. Published 2002-2026 (2005 included:
    the producer fills ESPN's text-less 2005-2008 plays from the NFL's GSIS feed (266 games in 2005); the rz / so
    points columns are 0 in 2002-2004); a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_team_usage
            df = load_nfl_adv_team_usage(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_team_usage`` -- the CFB twin
            * `espn_nfl_adv_team_usage <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team_usage>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_team_usage", seasons, return_as_pandas)


@overload
def load_nfl_adv_turnover(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_turnover(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_turnover(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_turnover(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL per-game turnover box (``espn_nfl_adv_turnover`` release).

    One row per (game, team), both teams of every game: the turnover section of sdv-py's
    NFLPlayProcess.create_box_score. turnovers, Int and fumbles_lost take ESPN's official team box (present on every
    published row) over the play-by-play counts kept in the *_pbp columns, and the gained-side columns are the
    opponent's lost-side values. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008
    plays from the NFL's GSIS feed (266 games in 2005); special-teams turnovers and pass breakups are 0 in
    2002-2004); a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_turnover
            df = load_nfl_adv_turnover(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_turnover`` -- the CFB twin
            * `espn_nfl_adv_turnover <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_turnover>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_turnover", seasons, return_as_pandas)


@overload
def load_nfl_drives(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_drives(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_drives(seasons: int | list[int] | bool | None, return_as_pandas: bool) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_drives(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL drives (``espn_nfl_drives`` release).

    One row per ESPN drive, unrolled from each game summary's drives block by sportsdataverse/nfl-data and stamped
    with game_id, season, week, season_type and nflverse_game_id. Published 2002-2026 (season = START year); the
    2026 asset also carries preseason games (season_type 1). start_yard_line and end_yard_line are measured from the
    home team's goal line, not the offense's; start_text has the offense-readable spot. A season with no asset
    raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_drives
            df = load_nfl_drives(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_drives`` -- the CFB twin
            * `espn_nfl_drives <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_drives>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("drives", seasons, return_as_pandas)


@overload
def load_nfl_player_box(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_player_box(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_player_box(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_player_box(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL player box score (``espn_nfl_player_box`` release).

    One row per (game, team, athlete, ESPN stat category): sportsdataverse/nfl-data turns each boxscore.players
    category's keys into columns, so only that category's columns are filled and every stat is ESPN's display string
    (cast before arithmetic). A passing row ESPN served without a QBR value (all 249 2026 preseason passing rows,
    plus 4 regular-season ones) lands in stat_1-stat_7 with the named passing columns null; the 2020 and 2022-2025
    assets have no stat_* columns, so a multi-season read null-fills them, while in 2002-2005 every passing row
    lands in stat_1-stat_7 and the named passing columns are absent. Published 2002-2026 (season = START year; 2026
    includes preseason games). A season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_player_box
            df = load_nfl_player_box(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_player_box`` -- the CFB twin
            * `espn_nfl_player_box <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_player_box>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("player_box", seasons, return_as_pandas)


@overload
def load_nfl_espn_depth_charts(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_espn_depth_charts(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_espn_depth_charts(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_espn_depth_charts(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL team depth charts (daily snapshots) (``espn_nfl_depthcharts`` release).

    ESPN NFL team depth charts, snapshotted daily by cfbfastR-cfb-data's espn_depthcharts_daily_snapshot (parser:
    sportsdataverse.espn_snapshots.parse_depthchart_snapshot): one row per (as_of_date, team, position slot, depth
    rank), so filter to one as_of_date (the latest is the current chart) before counting players. Each team lists
    three groups (offense, a defensive front, special teams), so one player can hold several slots. Only season 2026
    is published: first snapshot 2026-09-08, 94 snapshot dates through 2026-12-15 (2026-10-05, 11-23, 11-30, 12-07
    and 12-09 have no snapshot). Named load_nfl_espn_depth_charts because load_nfl_depth_charts reads nflverse's
    depth charts.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2026 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2026.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_espn_depth_charts
            df = load_nfl_espn_depth_charts(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nfl_depth_charts`` -- nflverse's NFL depth charts
            * `espn_nfl_depthcharts <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_depthcharts>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("espn_depth_charts", seasons, return_as_pandas)


@overload
def load_nfl_adv_team(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_adv_team(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_adv_team(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_adv_team(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL advanced box score's team section (``espn_nfl_adv_team`` release).

    One row per (game, offense): the team section of the advanced box score, with success, explosiveness, EPA,
    scoring opportunities, havoc allowed, penalties and turnovers, computed from ESPN's plays. The NFL twin of
    load_cfb_adv_team. Published 2002-2026 (2005 included: the producer fills ESPN's text-less 2005-2008 plays
    from the NFL's GSIS feed). The 2026 file holds preseason games as well, so filter on season_type.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2002 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_adv_team
            df = load_nfl_adv_team(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_cfb_adv_team`` -- the CFB twin
            * `espn_nfl_adv_team <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_adv_team>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("adv_team", seasons, return_as_pandas)


@overload
def load_nfl_team_box(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_box(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_team_box(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_box(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's NFL team box scores (``espn_nfl_team_box`` release).

    One row per (game, team): ESPN's team box score, with ESPN's own statistic names and text values as published.
    Cast the counts before arithmetic, and split the paired ones ("4-12", "16/26"). Published 2002-2026.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2002 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_box
            df = load_nfl_team_box(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nfl_adv_team`` -- the advanced team box score
            * `espn_nfl_team_box <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_box>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_box", seasons, return_as_pandas)
