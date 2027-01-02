"""SDV-native NFL reference tables (the ``nfl_*`` release tags built by nfl-data), ESPN's power index, and the release
registry every lane G NFL loader reads through.

ESPN's team box scores (``load_nfl_team_box``, ``load_nfl_adv_team``) are here too, which keeps
:mod:`sportsdataverse.nfl.nfl_adv_loaders` under the 1,500-line limit.

Hand-written (NFL is not a generated-loader league), so a season with no asset raises ``NoDataError``,
as in :mod:`sportsdataverse.nfl.nfl_loaders`. ``releases.yaml`` carries each loader's docs metadata;
``tests/release/test_tag_release_loaders.py`` pins it to ``_NFL_TAG_RELEASES``.
"""

from __future__ import annotations

from typing import Literal, overload

import pandas as _pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int64
from sportsdataverse.config import SDVRELEASES
from sportsdataverse.nfl import nfl_loaders as _nfl
from sportsdataverse.nfl.cache import cached_loader

__all__ = [
    "load_nfl_adv_team",
    "load_nfl_coaches",
    "load_nfl_defense_vs_position",
    "load_nfl_futures",
    "load_nfl_league_averages",
    "load_nfl_metric_curves",
    "load_nfl_odds",
    "load_nfl_paper_index_games",
    "load_nfl_player_percentiles",
    "load_nfl_receiving",
    "load_nfl_rolling_windows",
    "load_nfl_rushing",
    "load_nfl_team_adjustment_ledger",
    "load_nfl_team_box",
    "load_nfl_team_opponent_splits",
    "load_nfl_team_power_index",
    "load_nfl_transactions",
    "load_nfl_yahoo_injuries",
]

#: ``load_nfl_<name>`` -> (release url template, first published season, id columns cast to Int64)
_NFL_TAG_RELEASES: dict[str, tuple[str, int, tuple[str, ...]]] = {
    "adv_defensive": (SDVRELEASES + "espn_nfl_adv_defensive/adv_defensive_{season}.parquet", 2002, ()),
    "adv_defensive_players": (
        SDVRELEASES + "espn_nfl_adv_defensive_players/adv_defensive_players_{season}.parquet",
        2002,
        (),
    ),
    "adv_drive_scripting": (
        SDVRELEASES + "espn_nfl_adv_drive_scripting/adv_drive_scripting_{season}.parquet",
        2002,
        (),
    ),
    "adv_drives": (SDVRELEASES + "espn_nfl_adv_drives/adv_drives_{season}.parquet", 2002, ()),
    "adv_passing": (SDVRELEASES + "espn_nfl_adv_passing/adv_passing_{season}.parquet", 2002, ()),
    "adv_player_usage": (
        SDVRELEASES + "espn_nfl_adv_player_usage/adv_player_usage_{season}.parquet",
        2002,
        ("player_id",),
    ),
    "adv_position_group_tackles": (
        SDVRELEASES + "espn_nfl_adv_position_group_tackles/adv_position_group_tackles_{season}.parquet",
        2014,
        (),
    ),
    "adv_position_group_usage": (
        SDVRELEASES + "espn_nfl_adv_position_group_usage/adv_position_group_usage_{season}.parquet",
        2014,
        (),
    ),
    "adv_receiving": (SDVRELEASES + "espn_nfl_adv_receiving/adv_receiving_{season}.parquet", 2002, ()),
    "adv_rushing": (SDVRELEASES + "espn_nfl_adv_rushing/adv_rushing_{season}.parquet", 2002, ()),
    "adv_situational": (SDVRELEASES + "espn_nfl_adv_situational/adv_situational_{season}.parquet", 2002, ()),
    "adv_specialists": (SDVRELEASES + "espn_nfl_adv_specialists/adv_specialists_{season}.parquet", 2002, ()),
    "adv_st_blocks": (SDVRELEASES + "espn_nfl_adv_st_blocks/adv_st_blocks_{season}.parquet", 2005, ("player_id",)),
    "adv_st_kickers": (SDVRELEASES + "espn_nfl_adv_st_kickers/adv_st_kickers_{season}.parquet", 2002, ("player_id",)),
    "adv_st_punters": (SDVRELEASES + "espn_nfl_adv_st_punters/adv_st_punters_{season}.parquet", 2002, ("player_id",)),
    "adv_st_returners": (
        SDVRELEASES + "espn_nfl_adv_st_returners/adv_st_returners_{season}.parquet",
        2002,
        ("player_id",),
    ),
    "adv_st_team": (SDVRELEASES + "espn_nfl_adv_st_team/adv_st_team_{season}.parquet", 2002, ()),
    "adv_tackles": (SDVRELEASES + "espn_nfl_adv_tackles/adv_tackles_{season}.parquet", 2014, ("player_id",)),
    "adv_team_usage": (SDVRELEASES + "espn_nfl_adv_team_usage/adv_team_usage_{season}.parquet", 2002, ()),
    "adv_turnover": (SDVRELEASES + "espn_nfl_adv_turnover/adv_turnover_{season}.parquet", 2002, ()),
    "drives": (SDVRELEASES + "espn_nfl_drives/drives_{season}.parquet", 2002, ()),
    "player_box": (SDVRELEASES + "espn_nfl_player_box/player_box_{season}.parquet", 2002, ()),
    "espn_depth_charts": (SDVRELEASES + "espn_nfl_depthcharts/depthcharts_{season}.parquet", 2026, ()),
    "espn_pbp": (SDVRELEASES + "espn_nfl_pbp/play_by_play_{season}.parquet", 2002, ()),
    "defense_vs_position": (SDVRELEASES + "nfl_defense_vs_position/defense_vs_position_{season}.parquet", 1999, ()),
    "league_averages": (SDVRELEASES + "nfl_league_averages/league_averages_{season}.parquet", 1999, ()),
    "metric_curves": (SDVRELEASES + "nfl_metric_curves/metric_curves_{season}.parquet", 1999, ("team_id",)),
    "player_percentiles": (SDVRELEASES + "nfl_player_percentiles/player_percentiles_{season}.parquet", 1999, ()),
    "receiving": (SDVRELEASES + "nfl_receiving/receiving_{season}.parquet", 1999, ()),
    "rolling_windows": (SDVRELEASES + "nfl_rolling_windows/rolling_windows_{season}.parquet", 2002, ("team_id",)),
    "rushing": (SDVRELEASES + "nfl_rushing/rushing_{season}.parquet", 1999, ()),
    "team_adjustment_ledger": (
        SDVRELEASES + "nfl_team_adjustment_ledger/team_adjustment_ledger_{season}.parquet",
        1999,
        (),
    ),
    "team_opponent_splits": (SDVRELEASES + "nfl_team_opponent_splits/team_opponent_splits_{season}.parquet", 1999, ()),
    "team_power_index": (
        SDVRELEASES + "espn_nfl_team_power_index/team_power_index_{season}.parquet",
        2015,
        ("team_id",),
    ),
    "adv_team": (SDVRELEASES + "espn_nfl_adv_team/adv_team_{season}.parquet", 2002, ()),
    "coaches": (SDVRELEASES + "espn_nfl_coaches/coaches_{season}.parquet", 2026, ()),
    "futures": (SDVRELEASES + "espn_nfl_futures/futures_{season}.parquet", 2026, ()),
    "odds": (SDVRELEASES + "yahoo_nfl_odds/odds_{season}.parquet", 2026, ()),
    "paper_index_games": (SDVRELEASES + "nfl_paper_index_games/paper_index_games_{season}.parquet", 2002, ()),
    "team_box": (SDVRELEASES + "espn_nfl_team_box/team_box_{season}.parquet", 2002, ()),
    "transactions": (SDVRELEASES + "yahoo_nfl_transactions/transactions_{season}.parquet", 2026, ()),
    "yahoo_injuries": (SDVRELEASES + "yahoo_nfl_injuries/injuries_{season}.parquet", 2026, ()),
    "adjusted_breakdowns": (SDVRELEASES + "nfl_adjusted_breakdowns/adjusted_breakdowns_{season}.parquet", 1999, ()),
    "espn_injuries": (SDVRELEASES + "espn_nfl_injuries/injuries_{season}.parquet", 2026, ()),
    "espn_transactions": (SDVRELEASES + "espn_nfl_transactions/transactions_{season}.parquet", 2026, ()),
    "event_odds": (SDVRELEASES + "espn_nfl_event_odds/event_odds_{season}.parquet", 2026, ()),
    "game_officials": (SDVRELEASES + "nfl_officials/officials_{season}.parquet", 1999, ()),
    "injury_report": (SDVRELEASES + "nfl_injuries/injuries_{season}.parquet", 2009, ()),
    "passing": (SDVRELEASES + "nfl_passing/passing_{season}.parquet", 1999, ()),
    "play_participants": (
        SDVRELEASES + "espn_nfl_play_participants/play_participants_{season}.parquet",
        2014,
        (
            "kicker_player_id",
            "returner_player_id",
            "tackler_player_id",
            "rusher_player_id",
            "assisted_by_player_id",
            "passer_player_id",
            "receiver_player_id",
            "penalized_player_id",
            "sacked_by_player_id",
            "punter_player_id",
            "other_player_id",
            "pass_defender_player_id",
            "scorer_player_id",
            "pat_scorer_player_id",
            "snapper_player_id",
            "holder_player_id",
            "kicker_position_id",
            "returner_position_id",
            "tackler_position_id",
            "rusher_position_id",
            "assisted_by_position_id",
            "passer_position_id",
            "receiver_position_id",
            "penalized_position_id",
            "sacked_by_position_id",
            "punter_position_id",
            "other_position_id",
            "pass_defender_position_id",
            "scorer_position_id",
            "pat_scorer_position_id",
            "snapper_position_id",
            "holder_position_id",
            "recoverer_player_id",
            "fumbler_player_id",
            "forced_by_player_id",
            "recoverer_position_id",
            "fumbler_position_id",
            "forced_by_position_id",
            "pat_passer_player_id",
            "pat_passer_position_id",
            "blocker_player_id",
            "blocker_position_id",
            "pat_rusher_player_id",
            "pat_rusher_position_id",
        ),
    ),
    "player_war": (SDVRELEASES + "nfl_player_war/nfl_player_war_{season}.parquet", 2006, ()),
    "special_teams_phase": (SDVRELEASES + "nfl_special_teams_phase/special_teams_phase_{season}.parquet", 1999, ()),
    "team_summaries": (SDVRELEASES + "nfl_team_summaries/team_summaries_{season}.parquet", 1999, ()),
    "team_week_profile": (SDVRELEASES + "nfl_team_week_profile/team_week_profile_{season}.parquet", 1999, ()),
}


def _load_nfl_tag_release(
    name: str, seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Read every requested season of one ``_NFL_TAG_RELEASES`` dataset.

    A season below the dataset's floor raises ``SeasonNotFoundError`` and a season with no
    published asset raises ``NoDataError`` (the hand-written-loader contract). Each season's
    id columns are cast to Int64 where every value is an integer (ESPN ids published as
    numeric strings) before the seasons are unioned with ``diagonal_relaxed``.
    """
    url, floor, ids = _NFL_TAG_RELEASES[name]
    frames = _nfl._fetch_nfl_seasons(seasons, floor, lambda s: url.format(season=s), progress=False)
    data = _nfl._concat_seasons([_cast_ids_int64(frame, list(ids)) for frame in frames])
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@overload
def load_nfl_defense_vs_position(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_defense_vs_position(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_defense_vs_position(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_defense_vs_position(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL defense-vs-position table (``nfl_defense_vs_position`` release).

    One row per (season, defense team_id, position_group QB / RB / WR / TE): what each NFL defense allowed to that
    offensive group, sdv-py's defense_vs_position over one season of nfl_model_pbp, regular season + postseason,
    with groups from the nflverse season roster (nfl-data stage 08). Published 1999-2026 (31 teams before 2002); a
    season with no asset raises NoDataError. Every _pct reads higher = better defense. unattributed_target_share on
    the WR / TE rows is the share of passes naming no receiver (at most 0.11 in 1999, 0.044 in 2003, 0.057 in 2026).

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_defense_vs_position
            df = load_nfl_defense_vs_position(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_defense_vs_position`` -- the CFB twin
            * `nfl_defense_vs_position <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_defense_vs_position>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("defense_vs_position", seasons, return_as_pandas)


@overload
def load_nfl_league_averages(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_league_averages(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_league_averages(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_league_averages(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL league averages (``nfl_league_averages`` release).

    One row per (season, level, entity, category, metric): the mean / median / sd / n baseline of every published
    metric column of nfl-data's team_summaries, passing, rushing and receiving tables plus the team-game frame
    behind load_nfl_percentiles (nfl-data stage 06, a port of cfbfastR-cfb-data's league_averages.py). The
    statistics describe the distribution of team, qualified-player or team-game rows over the population the _rank /
    _pct columns use, not a pooled per-play rate; regular season only, and level is always 'nfl'. Published
    1999-2026; a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_league_averages
            df = load_nfl_league_averages(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_league_averages`` -- the CFB twin
            * `nfl_league_averages <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_league_averages>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("league_averages", seasons, return_as_pandas)


@overload
def load_nfl_metric_curves(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_metric_curves(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_metric_curves(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_metric_curves(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL league, team and player rate curves (``nfl_metric_curves`` release).

    One row per (season, entity, metric, down, x bucket): league, team and player rate curves from sdv-py's
    metric_curves over one season of nfl_model_pbp, regular season + postseason (nfl-data stage 07): FG% by kick
    distance, completion% and EPA success by air yards, fourth-down conversion by yards to go, success by down x
    distance. Published 1999-2026; a season with no asset raises NoDataError, and a bucket with no attempt has no
    row. team_id (an ESPN team id, published as String) is cast to Int64. entity_id stays String: player rows carry
    the ESPN athlete id re-keyed from the gsis id (kept in gsis_id), but a player with no ESPN match keeps his gsis
    id there (id_source 'gsis'; no such row in 2026).

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``team_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_metric_curves
            df = load_nfl_metric_curves(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_metric_curves`` -- the CFB twin
            * `nfl_metric_curves <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_metric_curves>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("metric_curves", seasons, return_as_pandas)


@overload
def load_nfl_player_percentiles(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_player_percentiles(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_player_percentiles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_player_percentiles(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL player percentile ladder (``nfl_player_percentiles`` release).

    One row per (position_group, pctile): the value of every ranked player metric at the 1st-99th percentile of the
    season's qualifiers of nfl-data's passing, rushing or receiving table, the thresholds behind those tables' _pct
    columns (nfl-data stage 06, regular season). Not the same table as load_nfl_percentiles (the team-game ladder):
    position_group names the player table, not a roster position, and a metric that table does not rank is null on
    its rows. Qualifiers: 14 dropbacks, 6.25 carries or 1.875 targets per team game. Published 1999-2026; a season
    with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_player_percentiles
            df = load_nfl_player_percentiles(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_nfl_percentiles`` -- the team-game percentile ladder
            * `nfl_player_percentiles <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_percentiles>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("player_percentiles", seasons, return_as_pandas)


@overload
def load_nfl_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_receiving(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_receiving(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL player receiving season table (``nfl_receiving`` release).

    One row per receiver per team per regular season (a player traded mid-season has a row for each team): targets,
    EPA, yards, catch rate and the spread of his per-game EPA, with a rank, percentile and position-group percentile
    for each leaderboard metric (nfl-data stage 06 over nfl_model_pbp). Targets are thrown passes naming the
    receiver on pass / run scrimmage plays that stood; in 2003-2008, whose feed names no receiver on incompletions,
    the producer fills him from the play description as nflfastR does. Ranks and percentiles are among qualifiers,
    1.875 targets per team game. Published 1999-2026; a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_receiving
            df = load_nfl_receiving(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_receiving`` -- the CFB twin
            * `nfl_receiving <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_receiving>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("receiving", seasons, return_as_pandas)


@overload
def load_nfl_rolling_windows(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_rolling_windows(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_rolling_windows(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_rolling_windows(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL rolling-window form table (``nfl_rolling_windows`` release).

    One row per (entity, window_unit, metric, window_n): a player's last-N dropbacks / targets / carries or a team's
    last-N plays, EPA per play and success rate against the previous N, the season start and the career baseline,
    from sdv-py's rolling_windows over every espn_nfl_pbp season 2002..season (nfl-data espn stage 64), scrimmage
    plays on downs 1-4 with an EPA, regular season + postseason, Pro Bowl excluded. Published 2002-2026, each
    computed through the season's last game in the pbp (as_of_date); a season with no asset raises NoDataError.
    team_id (an ESPN team id, published as String) is cast to Int64; entity_id (ESPN athlete or team id) stays
    String, as rolling_windows emits it.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2002 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table (``team_id`` cast to Int64).
            Multi-season reads are unioned with ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no
            columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_rolling_windows
            df = load_nfl_rolling_windows(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_rolling_windows`` -- the CFB twin
            * `nfl_rolling_windows <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rolling_windows>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("rolling_windows", seasons, return_as_pandas)


@overload
def load_nfl_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_rushing(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_rushing(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL player rushing season table (``nfl_rushing`` release).

    One row per rusher per team per regular season (a player traded mid-season has a row for each team): carries,
    EPA, yards, yardage tiers, stuff rate, a one-score split and the spread of his per-game EPA, with a rank,
    percentile and position-group percentile for each leaderboard metric (nfl-data stage 06 over nfl_model_pbp).
    Carries are designed rushes on pass / run scrimmage plays that stood; a QB scramble is a dropback and is not
    here. Ranks and percentiles are among qualifiers, 6.25 carries per team game. Published 1999-2026; a season with
    no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_rushing
            df = load_nfl_rushing(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_rushing`` -- the CFB twin
            * `nfl_rushing <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rushing>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("rushing", seasons, return_as_pandas)


@overload
def load_nfl_team_adjustment_ledger(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_adjustment_ledger(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_team_adjustment_ledger(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_adjustment_ledger(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL opponent-adjustment ledger (``nfl_team_adjustment_ledger`` release).

    One row per team per regular-season game: nfl-data team_summaries' opponent-adjusted net EPA per play
    (net_adj_epa) laid out game by game, sdv-py's cfb_adjusted_epa_ledger on stage 06's own play frame (nfl-data
    stage 10). Each team's contribution sums to its net_adj_epa (gated within 1e-9 before publishing) and
    raw_contribution + schedule_contribution = contribution on every row; the fit uses the whole season, so the
    table is in-sample and descriptive. Published 1999-2026; a season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_adjustment_ledger
            df = load_nfl_team_adjustment_ledger(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_team_adjustment_ledger`` -- the CFB twin
            * `nfl_team_adjustment_ledger <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_adjustment_ledger>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_adjustment_ledger", seasons, return_as_pandas)


@overload
def load_nfl_team_opponent_splits(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_opponent_splits(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_team_opponent_splits(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_opponent_splits(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL team opponent splits (``nfl_team_opponent_splits`` release).

    One row per team per regular-season game (two per game): the team's offensive EPA per play, success rate, pass /
    rush splits and the final score, from the same scrimmage frame as nfl-data team_summaries' EPAplay_off (nfl-data
    stage 06), so weighting a team's rows by plays gives back its season value. A side with no scrimmage snap has no
    row (the 2022 BUF-CIN no-contest is absent); 1999's week-1 games have no ESPN event id. Published 1999-2026; a
    season with no asset raises NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 1999 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 1999.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_opponent_splits
            df = load_nfl_team_opponent_splits(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_team_opponent_splits`` -- the CFB twin
            * `nfl_team_opponent_splits <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_team_opponent_splits>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_opponent_splits", seasons, return_as_pandas)


@overload
def load_nfl_team_power_index(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_team_power_index(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_team_power_index(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_team_power_index(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's NFL Football Power Index table (``espn_nfl_team_power_index`` release).

    One row per team and read date (``as_of_date``): the rating, its offense, defense and special teams parts,
    efficiencies, schedule ranks and season odds. Seasons to 2025 were read once and hold the last table ESPN
    computed; from 2026 a row per team is added every day, so keep the last ``as_of_date`` for the newest table.
    ``last_updated`` says when ESPN computed it, and that is not always the end of a season: 2015 to 2019 were all
    computed in October 2020 and 2022 says December 2022. Published 2015-2026; a season with no asset raises
    NoDataError.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2024 = the
            2024-25 season), 2015 through the current season. Each season is one release asset. ``None`` loads the
            current season, ``True`` every published season, and ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame or pandas.DataFrame: The published columns, in the order of the returns table. Multi-season reads are unioned with
            ``diagonal_relaxed``. ``seasons=[]`` gives an empty frame with no columns.

    Raises:
        SeasonNotFoundError: If a requested season is before 2015.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_power_index
            df = load_nfl_team_power_index(seasons=[2024])
            print(df.sort("fpirank").select("team_abbreviation", "fpi").head())

        See Also:
            * ``load_cfb_fpi_weekly`` -- college football's FPI, week by week
            * `espn_nfl_team_power_index <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_power_index>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("team_power_index", seasons, return_as_pandas)


@overload
def load_nfl_coaches(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_coaches(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_coaches(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_coaches(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's daily NFL head coach snapshots (``espn_nfl_coaches`` release).

    ESPN's NFL head coaches as captured daily: one row per (snapshot day, team), 32 a day. A change of coach shows
    as a new coach_id from one as_of_date to the next. Snapshots start on December 16, 2026 and are only added to;
    ESPN lists the current coach, so nothing before that day is dated here.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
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

            from sportsdataverse.nfl import load_nfl_coaches
            df = load_nfl_coaches(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nfl_futures`` -- the futures board captured the same way
            * `espn_nfl_coaches <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_coaches>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("coaches", seasons, return_as_pandas)


@overload
def load_nfl_futures(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_futures(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_futures(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_futures(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN's daily NFL futures snapshots (``espn_nfl_futures`` release).

    ESPN's NFL futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team).
    Markets cover the Super Bowl, conferences, divisions, making the playoffs, awards and season leaders; every
    price so far is DraftKings'. A market still open repeats on every as_of_date, so filter to one snapshot before
    counting. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history, so 2026 is the
    first season.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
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

            from sportsdataverse.nfl import load_nfl_futures
            df = load_nfl_futures(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nhl_futures`` -- the NHL board
            * `espn_nfl_futures <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_futures>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("futures", seasons, return_as_pandas)


@overload
def load_nfl_odds(seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def load_nfl_odds(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_odds(seasons: int | list[int] | bool | None, return_as_pandas: bool) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_odds(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load Yahoo's daily NFL betting line snapshots (``yahoo_nfl_odds`` release).

    Yahoo's NFL betting lines as captured daily: one row per (snapshot day, game, bet, option), covering money
    lines, spreads and totals with the share of wagers on each side where Yahoo gives it. An open bet repeats on
    every as_of_date. Snapshots start on December 16, 2026 and are only added to, so 2026 is the first season. For
    one closing line per game across seasons use the spread columns of load_nfl_schedule.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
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

            from sportsdataverse.nfl import load_nfl_odds
            df = load_nfl_odds(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nba_odds`` -- the NBA lines
            * `yahoo_nfl_odds <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_odds>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("odds", seasons, return_as_pandas)


@overload
def load_nfl_paper_index_games(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_paper_index_games(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_paper_index_games(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_paper_index_games(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the NFL Paper Index, game by game (``nfl_paper_index_games`` release).

    One row per (game, team), two per game: the Paper Index (the win share each team's play deserved) and the
    eight margins it is fitted on, built from ESPN's plays. Games need at least 20 scrimmage snaps on both sides.
    Shares are fitted on who won, so read them as a description of a finished game, not as a forecast;
    paper_index_span says which seasons the fit saw. Published 2002-2026.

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

            from sportsdataverse.nfl import load_nfl_paper_index_games
            df = load_nfl_paper_index_games(seasons=[2025])
            print(df.shape)

        See Also:
            * ``load_cfb_paper_index_games`` -- the CFB twin
            * `nfl_paper_index_games <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_paper_index_games>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("paper_index_games", seasons, return_as_pandas)


@overload
def load_nfl_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_transactions(seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]) -> _pd.DataFrame: ...


@overload
def load_nfl_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_transactions(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load Yahoo's NFL transactions (``yahoo_nfl_transactions`` release).

    Yahoo's NFL transaction pages: one row per (transaction, club page that lists it), covering signings,
    releases, trades, waiver claims, practice squad and injured reserve moves. A move between two clubs is on both
    clubs' pages, so it has two rows with different yahoo_team_id; to count it once, keep one row per
    transaction_date, yahoo_player_id, type_id, yahoo_team_from_id and yahoo_team_to_id. Rows are kept after they
    leave Yahoo's page. The 2026 file starts on February 8, 2026, and 2026 is the first season.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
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

            from sportsdataverse.nfl import load_nfl_transactions
            df = load_nfl_transactions(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nfl_yahoo_injuries`` -- Yahoo's injury list
            * `yahoo_nfl_transactions <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_transactions>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("transactions", seasons, return_as_pandas)


@overload
def load_nfl_yahoo_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[False] = False
) -> pl.DataFrame: ...


@overload
def load_nfl_yahoo_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: Literal[True]
) -> _pd.DataFrame: ...


@overload
def load_nfl_yahoo_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool
) -> pl.DataFrame | _pd.DataFrame: ...


@cached_loader
def load_nfl_yahoo_injuries(
    seasons: int | list[int] | bool | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load Yahoo's daily NFL injury list snapshots (``yahoo_nfl_injuries`` release).

    Yahoo's NFL injury list as captured daily: one row per (snapshot day, player). An injury that stays listed
    repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on December 16,
    2026 and are only added to, so 2026 is the first season. load_nfl_injuries is nflverse's table of the official
    weekly reports, 2009 on, with practice status.

    Args:
        seasons (int | list[int] | bool | None): Seasons to load, as the season's starting calendar year (2026 =
            the 2026-27 season), 2026 through the current season. Each season is one release asset. ``None`` loads
            the current season, ``True`` every published season, and ``[]`` an empty frame (no request).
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

            from sportsdataverse.nfl import load_nfl_yahoo_injuries
            df = load_nfl_yahoo_injuries(seasons=[2026])
            print(df.shape)

        See Also:
            * ``load_nfl_injuries`` -- nflverse's official weekly reports
            * `yahoo_nfl_injuries <https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_injuries>`_ --
              the release and its assets
    """
    return _load_nfl_tag_release("yahoo_injuries", seasons, return_as_pandas)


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
