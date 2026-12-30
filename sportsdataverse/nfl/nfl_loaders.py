from __future__ import annotations

from collections.abc import Callable, Iterable as _Iterable
from typing import List

import pandas as _pd
import polars as pl
from tqdm import tqdm

from sportsdataverse._codegen_runtime import _as_season_list, _fetch_csv, _fetch_release_parquet
from sportsdataverse.config import (
    NFL_BASE_URL,
    NFL_COMBINE_URL,
    NFL_CONTRACTS_URL,
    NFL_DEPTH_CHARTS_URL,
    NFL_DRAFT_PICKS_URL,
    NFL_ESPN_COACH_CAREERS_URL,
    NFL_ESPN_FOOTBALL_URL,
    NFL_ESPN_QBR_SEASON_URL,
    NFL_ESPN_QBR_WEEK_URL,
    NFL_FF_OPPORTUNITY_URL,
    NFL_FF_PLAYERIDS_URL,
    NFL_FF_RANKINGS_ALL_URL,
    NFL_FF_RANKINGS_DRAFT_URL,
    NFL_FF_RANKINGS_WEEK_URL,
    NFL_FTN_CHARTING_URL,
    NFL_GROUPS_URL,
    NFL_INJURIES_URL,
    NFL_MODEL_PBP_URL,
    NFL_NGS_PASSING_URL,
    NFL_NGS_RECEIVING_URL,
    NFL_NGS_RUSHING_URL,
    NFL_NGS_SDV_URL,
    NFL_OFFICIALS_URL,
    NFL_PBP_PARTICIPATION_URL,
    NFL_PFR_SEASON_DEF_URL,
    NFL_PFR_SEASON_PASS_URL,
    NFL_PFR_SEASON_REC_URL,
    NFL_PFR_SEASON_RUSH_URL,
    NFL_PFR_WEEK_DEF_URL,
    NFL_PFR_WEEK_PASS_URL,
    NFL_PFR_WEEK_REC_URL,
    NFL_PERCENTILES_URL,
    NFL_PFR_WEEK_RUSH_URL,
    NFL_PLAYER_STATS_WEEK_URL,
    NFL_PLAYER_URL,
    NFL_RATINGS_WEEKLY_URL,
    NFL_ROSTER_URL,
    NFL_SDV_ESPN_QBR_SEASON_URL,
    NFL_SDV_ESPN_QBR_WEEK_URL,
    NFL_SDV_PLAYER_STATS_URL,
    NFL_SDV_PLAYER_URL,
    NFL_SDV_ROSTER_URL,
    NFL_SDV_TEAM_STATS_URL,
    NFL_SNAP_COUNTS_URL,
    NFL_TEAM_GROUP_SEASONS_URL,
    NFL_TEAM_LOGO_URL,
    NFL_TEAM_SCHEDULE_URL,
    NFL_TEAM_STATS_URL,
    NFL_TRADES_URL,
    NFL_WEEKLY_ROSTER_URL,
)
from sportsdataverse.errors import NoDataError as _NoDataError
from sportsdataverse.errors import season_not_found_error
from sportsdataverse.nfl.cache import cached_loader
from sportsdataverse.nfl.utils_date import get_current_nfl_season


def _nfl_season_list(seasons: int | _Iterable[int] | None, floor: int, *, roster: bool = False) -> list[int] | None:
    """The requested seasons, each checked against ``floor`` before any request (B-GB-14).

    nflreadpy's contract: ``None`` is the current season; ``True`` is every season, returned
    as ``None`` so the caller reads (or keeps) all of them; ``[]`` is no season, so the
    caller returns an empty frame without a request. An int or an iterable becomes a list.
    ``roster=True`` takes the current season on nflreadpy's roster calendar (the year turns
    on March 15; ``load_rosters`` / ``load_depth_charts``), not the season calendar.

    Raises:
        SeasonNotFoundError: a requested season is below ``floor``.
    """
    if seasons is True:
        return None
    season_list = _as_season_list(get_current_nfl_season(roster=roster) if seasons is None else seasons)
    for season in season_list:
        season_not_found_error(season, floor)
    return season_list


def _fetch_nfl_seasons(
    seasons: int | _Iterable[int] | None,
    floor: int,
    url: Callable[[int], str],
    *,
    progress: bool = True,
    roster: bool = False,
) -> list[pl.DataFrame]:
    """One release frame per requested season, read from ``url(season)`` (B-GB-14).

    ``True`` reads every season from ``floor`` through the current one, of which only the
    current season may be missing (nflverse has not built it yet) and is skipped. ``None``
    reads the current season and ``[]`` reads nothing. A season the caller named that has
    no asset raises ``NoDataError``, as does a gap anywhere else. ``progress`` shows a tqdm
    bar (off for the loaders that never had one, and for no season); ``roster`` is
    :func:`_nfl_season_list`'s.
    """
    season_list = _nfl_season_list(seasons, floor, roster=roster)
    every = season_list is None
    if season_list is None:
        season_list = list(range(floor, get_current_nfl_season(roster=roster) + 1))
    frames: list[pl.DataFrame] = []
    for season in tqdm(season_list, disable=not (progress and season_list)):
        try:
            frames.append(_fetch_release_parquet(url(season)))
        except _NoDataError:
            if not every or season != season_list[-1]:
                raise
    return frames


def _concat_seasons(frames: list[pl.DataFrame]) -> pl.DataFrame:
    # diagonal_relaxed: per-season release schemas drift (columns added or
    # dropped, and dtypes widened) -- union columns, null-fill gaps.
    return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()


@cached_loader
def load_nfl_pbp(
    seasons: List[int], return_as_pandas: bool = False, *, source: str = "nflverse"
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL play by play data going back to 1999

    Args:
        seasons (list): Used to define different seasons. 1999 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        source (str): Which enriched play-by-play release to read. ``"nflverse"`` (the
            default, also accepts ``None``) returns the nflverse/nflfastR
            ``play_by_play_{season}.parquet`` releases — full history from 1999,
            unchanged behavior. ``"sportsdataverse"`` / ``"sdv"`` returns the
            SDV-native ``nfl_model_pbp`` release: a Python-built, nflfastR-faithful
            enriched frame (ep/epa, wp/wpa/vegas_wp, cp/cpoe, xyac_*/air_epa) that
            covers 1999+ (28 assets, verified 2026-09-17) and drops administrative / timeout
            rows for a clean modeling subset. Any other value raises ``ValueError``.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing the play-by-plays available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        ValueError: If `season` is less than 1999, or `source` is not one of
            ``"nflverse"``, ``None``, ``"sportsdataverse"``, or ``"sdv"``.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            pbp = load_nfl_pbp(seasons=[2024])
            print(pbp.shape)

        Multi-season range::

            pbp = load_nfl_pbp(seasons=range(2020, 2025))

        SDV-native enriched play-by-play (Python-built, nflfastR-faithful
        EP/WP/CP/xYAC; published seasons only; admin/timeout rows dropped)::

            pbp_sdv = load_nfl_pbp(seasons=[2024], source="sdv")
            pbp_sdv.select(["ep", "epa", "wp", "wpa", "cp", "cpoe", "xyac_epa"]).head()

        With cache off (development workflow)::

            from sportsdataverse.nfl import load_nfl_pbp, update_config
            update_config(cache_mode="off")
            pbp = load_nfl_pbp(seasons=[2024])

        Pandas round-trip::

            pbp_pd = load_nfl_pbp(seasons=[2024], return_as_pandas=True)
            pbp_pd.head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings
            * `nflfastR`_ -- R sister package for NFL PBP

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
        .. _nflfastR: https://www.nflfastr.com
    """
    if source in ("nflverse", None):
        base_url = NFL_BASE_URL
    elif source in ("sportsdataverse", "sdv"):
        base_url = NFL_MODEL_PBP_URL
    else:
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 1999, lambda s: base_url.format(season=s)))
    if base_url == NFL_MODEL_PBP_URL:
        # counters sdv-py #1569 made Int64: the 2026 asset ships them so, 1999-2025 still Int32 (NM-0293)
        data = data.with_columns(pl.col(c).cast(pl.Int64) for c in ("series", "series_success") if c in data.columns)
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


def load_nfl_model_pbp(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV-native ``nfl_model_pbp`` enriched play-by-play release

    A named alias for ``load_nfl_pbp(seasons, source="sportsdataverse")`` -- the
    Python-built, nflfastR-faithful enriched frame published as
    ``nfl_model_pbp/model_pbp_{season}.parquet`` (28 assets, 1999-2026). The
    2026 asset, rebuilt daily, has 463 columns; 1999-2025 have 433 until they are
    republished. They lack the 30 newest columns: a load that includes 2026 fills them
    with null in the older seasons, while a load of 1999-2025 seasons only returns the
    433. The returns table lists the 2026 schema.
    ``series`` and ``series_success`` are Int64 in every season. It carries ep/epa, wp/wpa/vegas_wp,
    cp/cpoe and xyac_*/air_epa, and drops administrative / timeout rows for a
    clean modeling subset -- unlike the nflverse ``load_nfl_pbp`` default, which
    keeps them.

    **Seasons 2000, 2001 and 2002 are near-empty and must not be treated as
    complete** (measured 2026-09-02). Every game is present and the frame is
    full-width, so nothing errors and nothing looks wrong -- but the plays are
    missing: 2000 has 955 rows across 258 games (median 3 plays/game, 56% with a
    null ``play_type``), 2001 has 1,168 across 259, and 2002 has 7,772 across 267,
    against roughly 44,000 rows and 167 plays/game in 1999 and in every season
    from 2003 on. The cause is upstream and not this package: the NFL Shield feed
    serves drive-level and scoring data for those three seasons but almost no
    play-level rows, so the captured payloads are complete in every other respect.
    Any season aggregate spanning them is wrong, and any per-play rate is computed
    on ~2% of its denominator. Use ``source="nflverse"`` for 2000-2002, which
    carries full play-by-play. Tracking:
    `nfl-data#34 <https://github.com/sportsdataverse/nfl-data/issues/34>`_.

    Caching is inherited from the underlying ``load_nfl_pbp`` call, so this
    wrapper carries no ``@cached_loader`` of its own (a second layer would
    double-store every frame).

    Args:
        seasons (list): Used to define different seasons. 1999 is the earliest
            available season; 2000-2002 are published but near-empty (see above).
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing the enriched plays for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If any requested season is less than 1999.
        NoDataError: If a requested season has no published asset.
        AssetFetchError: If a release asset request fails (a 403 or an exhausted
            retry budget) -- never softened into an empty season.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_model_pbp
            pbp = load_nfl_model_pbp(seasons=[2024])
            print(pbp.shape)

        Multi-season range::

            pbp = load_nfl_model_pbp(seasons=range(2020, 2025))

        Pipeline next step (team EPA per play on early downs)::

            import polars as pl
            pbp.filter(pl.col("down") <= 2).group_by("posteam").agg(pl.col("epa").mean())

        See Also:
            * `nflfastR <https://www.nflfastr.com>`_ -- R sister package the enrichment is faithful to
            * `nflverse <https://nflverse.nflverse.com>`_ -- the alternative ``source="nflverse"`` release
    """
    return load_nfl_pbp(seasons, return_as_pandas=return_as_pandas, source="sportsdataverse")


@cached_loader
def load_nfl_schedule(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL schedule data

    Args:
        seasons (list): Used to define different seasons. 1999 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing the schedule for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        ValueError: If `season` is less than 1999.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_schedule
            schedule = load_nfl_schedule(seasons=[2024])
            schedule.shape

        Multi-season range::

            schedule = load_nfl_schedule(seasons=range(2020, 2025))

        Filter to a single week::

            import polars as pl
            week_one = load_nfl_schedule(seasons=[2024]).filter(pl.col("week") == 1)

        Pandas round-trip::

            schedule_pd = load_nfl_schedule(seasons=[2024], return_as_pandas=True)
            schedule_pd[["game_id", "home_team", "away_team", "week"]].head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    season_list = _nfl_season_list(seasons, 1999)
    # Upstream (nflverse-data `schedules/games`) is a single combined parquet
    # covering all seasons (1999-present). Read once and post-filter by season;
    # `[]` is an empty frame with no request (B-GB-14, nflreadpy contract).
    data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(NFL_TEAM_SCHEDULE_URL)
    if "season" in data.columns and season_list is not None:
        data = data.filter(pl.col("season").is_in(season_list))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# --- nflverse `stats_player` weekly release -> legacy `player_stats` contract ---
#
# nflverse FROZE the combined `player_stats.parquet` (last published 2025-05,
# 1999-2024) and now publishes `stats_player/stats_player_week_{season}.parquet`
# -- one asset per season, 1999-2026 (28 assets, verified 2026-09-20). Because
# that covers the frozen file's whole range there is no fallback branch: the
# frozen asset is never read.
#
# The weekly frame is a 150-column superset of the legacy 53. Reconciliation back
# to the legacy contract (four renames, one SIGN FLIP, one dropped column) keeps
# every downstream consumer working -- sdv-db's `nfl.player_stats` table and Game
# on Paper's player routes both select legacy names off it.
_PLAYER_STATS_RENAMES = {
    "team": "recent_team",
    "passing_interceptions": "interceptions",
    "sacks_suffered": "sacks",
}
# `sack_yards_lost` is the NEGATION of legacy `sack_yards` (legacy: 0..82 yards
# lost as a positive; weekly: -82..0). Renaming it would silently flip the sign
# on every sacked-QB row, so it is negated here instead.
_PLAYER_STATS_NEGATED = {"sack_yards": "sack_yards_lost"}
# Identity / context columns. Everything else in the contract is a STAT column,
# and a row is kept only when at least one stat is non-zero -- without that, the
# weekly release's defensive and offensive-line rows (~13k/season) arrive as
# all-null noise under a contract that has no column to hold their stats.
_PLAYER_STATS_IDENT = frozenset(
    {
        "player_id",
        "player_name",
        "player_display_name",
        "position",
        "position_group",
        "headshot_url",
        "recent_team",
        "team",
        "season",
        "week",
        "season_type",
        "opponent_team",
        "dakota",
    }
)

_PLAYER_STATS_SCHEMA: dict[str, pl.DataType] = {
    "player_id": pl.String,
    "player_name": pl.String,
    "player_display_name": pl.String,
    "position": pl.String,
    "position_group": pl.String,
    "headshot_url": pl.String,
    "recent_team": pl.String,
    "season": pl.Int32,
    "week": pl.Int32,
    "season_type": pl.String,
    "opponent_team": pl.String,
    "completions": pl.Int32,
    "attempts": pl.Int32,
    "passing_yards": pl.Float64,
    "passing_tds": pl.Int32,
    "interceptions": pl.Float64,
    "sacks": pl.Float64,
    "sack_yards": pl.Float64,
    "sack_fumbles": pl.Int32,
    "sack_fumbles_lost": pl.Int32,
    "passing_air_yards": pl.Float64,
    "passing_yards_after_catch": pl.Float64,
    "passing_first_downs": pl.Float64,
    "passing_epa": pl.Float64,
    "passing_2pt_conversions": pl.Int32,
    "pacr": pl.Float64,
    "dakota": pl.Float64,
    "carries": pl.Int32,
    "rushing_yards": pl.Float64,
    "rushing_tds": pl.Int32,
    "rushing_fumbles": pl.Float64,
    "rushing_fumbles_lost": pl.Float64,
    "rushing_first_downs": pl.Float64,
    "rushing_epa": pl.Float64,
    "rushing_2pt_conversions": pl.Int32,
    "receptions": pl.Int32,
    "targets": pl.Int32,
    "receiving_yards": pl.Float64,
    "receiving_tds": pl.Int32,
    "receiving_fumbles": pl.Float64,
    "receiving_fumbles_lost": pl.Float64,
    "receiving_air_yards": pl.Float64,
    "receiving_yards_after_catch": pl.Float64,
    "receiving_first_downs": pl.Float64,
    "receiving_epa": pl.Float64,
    "receiving_2pt_conversions": pl.Int32,
    "racr": pl.Float64,
    "target_share": pl.Float64,
    "air_yards_share": pl.Float64,
    "wopr": pl.Float64,
    "special_teams_tds": pl.Float64,
    "fantasy_points": pl.Float64,
    "fantasy_points_ppr": pl.Float64,
}

_PLAYER_STATS_KICKING_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int32,
    "week": pl.Int32,
    "season_type": pl.String,
    "player_id": pl.String,
    "team": pl.String,
    "player_name": pl.String,
    "player_display_name": pl.String,
    "position": pl.String,
    "position_group": pl.String,
    "headshot_url": pl.String,
    "fg_made": pl.Int32,
    "fg_att": pl.Float64,
    "fg_missed": pl.Int32,
    "fg_blocked": pl.Int32,
    "fg_long": pl.Float64,
    "fg_pct": pl.Float64,
    "fg_made_0_19": pl.Int32,
    "fg_made_20_29": pl.Int32,
    "fg_made_30_39": pl.Int32,
    "fg_made_40_49": pl.Int32,
    "fg_made_50_59": pl.Int32,
    "fg_made_60_": pl.Int32,
    "fg_missed_0_19": pl.Int32,
    "fg_missed_20_29": pl.Int32,
    "fg_missed_30_39": pl.Int32,
    "fg_missed_40_49": pl.Int32,
    "fg_missed_50_59": pl.Int32,
    "fg_missed_60_": pl.Int32,
    "fg_made_list": pl.String,
    "fg_missed_list": pl.String,
    "fg_blocked_list": pl.String,
    "fg_made_distance": pl.Float64,
    "fg_missed_distance": pl.Float64,
    "fg_blocked_distance": pl.Float64,
    "pat_made": pl.Int32,
    "pat_att": pl.Float64,
    "pat_missed": pl.Int32,
    "pat_blocked": pl.Int32,
    "pat_pct": pl.Float64,
    "gwfg_att": pl.Int32,
    "gwfg_distance": pl.Float64,
    "gwfg_made": pl.Int32,
    "gwfg_missed": pl.Int32,
    "gwfg_blocked": pl.Int32,
}


def _player_stats_to_legacy(data: pl.DataFrame, *, kicking: bool) -> pl.DataFrame:
    """Reconcile one ``stats_player_week`` season to the legacy ``player_stats`` contract.

    Args:
        data: One season's frame as published under the ``stats_player`` tag.
        kicking: ``True`` for the legacy kicking contract, ``False`` for offense.

    Returns:
        pl.DataFrame: The contracted columns, in the legacy order, at the legacy
        dtypes, filtered to rows carrying at least one non-zero contracted stat.
    """
    schema = _PLAYER_STATS_KICKING_SCHEMA if kicking else _PLAYER_STATS_SCHEMA
    if not kicking:
        data = data.rename({old: new for old, new in _PLAYER_STATS_RENAMES.items() if old in data.columns})
        data = data.with_columns(
            [(-pl.col(src)).alias(dest) for dest, src in _PLAYER_STATS_NEGATED.items() if src in data.columns]
        )
    # A column the weekly release no longer publishes (`dakota`) is emitted as
    # all-null rather than dropped, so the output column set never moves.
    data = data.with_columns(
        [pl.lit(None, dtype=dtype).alias(col) for col, dtype in schema.items() if col not in data.columns]
    )
    stats = [col for col in schema if col not in _PLAYER_STATS_IDENT]
    return (
        data.filter(pl.any_horizontal([pl.col(col).cast(pl.Float64, strict=False).fill_null(0) != 0 for col in stats]))
        .select(list(schema))
        .cast(schema)
    )


@cached_loader
def load_nfl_player_stats(
    seasons: List[int] | None = None, kicking: bool = False, return_as_pandas: bool = False, *, source: str = "nflverse"
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL player stats data

    Week-level player stats. For the default ``source="nflverse"`` this reads the
    live ``stats_player`` release (``stats_player_week_{season}.parquet``, one
    asset per season, 1999-2026) -- **not** the combined ``player_stats.parquet``,
    which nflverse froze in 2025-05 and which therefore ends at season 2024.

    The weekly release is a 150-column superset of the old combined file. To keep
    every downstream consumer working, the output is reconciled to ONE stable
    schema -- the legacy column set, in the legacy order, at the legacy dtypes:

    * **Renamed back:** ``team`` -> ``recent_team``, ``passing_interceptions`` ->
      ``interceptions``, ``sacks_suffered`` -> ``sacks``.
    * **Sign-flipped:** ``sack_yards_lost`` (negative upstream) is negated into
      ``sack_yards`` (positive yards lost), matching the legacy frame.
    * **Kept null:** ``dakota`` is no longer published upstream; the column
      remains, all-null, so the column set does not move.
    * **Dropped:** the ~100 added columns (``def_*``, ``pt_*``, punt/kickoff
      returns, yardage buckets, ``game_id``, ``passing_cpoe``, ...) are not
      emitted. ``kicking=True`` returns the legacy kicking contract, which the
      weekly release still carries in full (44/44 columns).
    * **Rows:** a row is kept when at least one contracted stat is non-zero, so
      the weekly release's defensive / offensive-line rows -- which have no
      column to land in under this contract -- do not arrive as all-null noise.

    Args:
        seasons (list): Seasons to load. 1999 is the earliest available season.
            ``None`` (the default) loads the current season, ``True`` every published
            season from 1999, and ``[]`` an empty frame (no request); nflreadpy's
            contract (``None`` used to load every season from 1999).
        kicking (bool): If True, load kicking stats. If False, load all other stats.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.
        source (str): Which player-stats release to read.
            ``"nflverse"`` (the default, also accepts ``None``) returns the
            nflverse published ``stats_player`` weekly release, reconciled to the
            legacy schema described above. ``"sportsdataverse"`` / ``"sdv"``
            returns the SDV-native ``nfl_player_stats`` release built by
            :func:`sportsdataverse.nfl.build_nfl_player_stats` from SDV-native
            play-by-play (1999-present, week-level, REG+POST) with its own
            columns, season-filtered but otherwise untouched. Any other value
            raises ``ValueError``.

    Returns:
        pl.DataFrame: Polars dataframe containing player stats. ``seasons=[]`` gives
        the contracted columns with no rows (nflverse source) or an empty frame with
        no columns (SDV source).

    Raises:
        SeasonNotFoundError: If any requested season is less than 1999.
        TypeError: If ``seasons`` is ``False`` -- the first positional argument used
            to be ``kicking``, so ``load_nfl_player_stats(False)`` is rejected loudly.
            ``True`` is nflreadpy's "every season".
        ValueError: If ``source`` is not one of ``"nflverse"``, ``None``,
            ``"sportsdataverse"``, or ``"sdv"``; or if ``kicking=True`` is
            combined with the SDV source (the SDV play-by-play surface lacks a
            ``kicker_player_id``, so kicking stats are nflverse-only).

    Note:
        ``kicking=True`` is **not available** for the SDV source: the SDV-native
        play-by-play does not carry ``kicker_player_id``, so kicking aggregates
        cannot be rebuilt. Request kicking stats from the default nflverse source
        instead.

    Example:
        Quick start (offense / defense / special teams)::

            from sportsdataverse.nfl import load_nfl_player_stats
            stats = load_nfl_player_stats()
            stats.shape

        SDV-native player stats (week-level, built from SDV play-by-play)::

            stats_sdv = load_nfl_player_stats(source="sdv")
            stats_sdv.select(["season", "week", "player_id", "attempts"]).head()

        Kicking-only stats (nflverse source only)::

            kicking = load_nfl_player_stats(seasons=[2025], kicking=True)

        A single season (2025 and 2026 live only in the weekly release)::

            stats_2025 = load_nfl_player_stats(seasons=[2025])

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if seasons is False:
        raise TypeError(
            "load_nfl_player_stats() takes `seasons` first; `kicking` is no longer positional. "
            "Call load_nfl_player_stats(kicking=True) instead."
        )
    if source in ("sportsdataverse", "sdv"):
        if kicking is True:
            raise ValueError(
                "kicking=True is not available for source='sdv': the SDV-native "
                "play-by-play lacks kicker_player_id, so kicking stats cannot be "
                "rebuilt. Use the default source='nflverse' for kicking stats."
            )
        # One combined parquet with its own (non-legacy) columns -- post-filter.
        season_list = _nfl_season_list(seasons, 1999)
        data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(NFL_SDV_PLAYER_STATS_URL)
        if "season" in data.columns and season_list is not None:
            data = data.filter(pl.col("season").is_in(season_list))
        return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data
    if source not in ("nflverse", None):
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")

    frames = [
        _player_stats_to_legacy(raw, kicking=kicking)
        for raw in _fetch_nfl_seasons(seasons, 1999, lambda s: NFL_PLAYER_STATS_WEEK_URL.format(season=s))
    ]
    schema = _PLAYER_STATS_KICKING_SCHEMA if kicking else _PLAYER_STATS_SCHEMA
    # Every frame is already at the one contracted schema, so a plain concat is
    # enough -- no diagonal union that could reintroduce an upstream column.
    data = pl.concat(frames) if frames else pl.DataFrame(schema=schema)
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# NextGen Stats URL dispatch table. Used by load_nfl_nextgen_stats and the
# 3 deprecated per-stat-type aliases.
_NFL_NGS_URLS = {
    "passing": NFL_NGS_PASSING_URL,
    "rushing": NFL_NGS_RUSHING_URL,
    "receiving": NFL_NGS_RECEIVING_URL,
}


@cached_loader
def load_nfl_nextgen_stats(
    seasons: List[int],
    stat_type: str = "passing",
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL NextGen Stats data going back to 2016.

    Unified loader that consolidates the per-stat-type NextGen Stats
    accessors. Mirrors the API surface of nflreadpy's
    ``load_nextgen_stats`` so downstream code can swap engines without
    changing call sites.

    Args:
        seasons (list[int]): Seasons to filter to. The upstream parquet
            covers a single combined file per stat type — ``seasons`` is
            applied as a post-filter on the ``season`` column.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        stat_type (str): One of ``"passing"``, ``"rushing"``,
            ``"receiving"``. Defaults to ``"passing"``.
        return_as_pandas (bool): If True, returns a pandas dataframe.
            If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing NextGen Stats data
            for the requested ``stat_type`` and ``seasons``.
            ``seasons=[]`` gives an empty frame with no columns; schema'd empty
            frames come with the dtype contract.

    Raises:
        ValueError: If ``stat_type`` is not one of the allowed values.
        SeasonNotFoundError: If any season is less than 2016.

    Example:
        Passing NextGen stats (default)::

            from sportsdataverse.nfl import load_nfl_nextgen_stats
            ngs_pass = load_nfl_nextgen_stats(seasons=[2024], stat_type="passing")

        Rushing NextGen stats::

            ngs_rush = load_nfl_nextgen_stats(seasons=[2024], stat_type="rushing")

        Receiving NextGen stats with a follow-up filter::

            import polars as pl
            ngs_rec = (
                load_nfl_nextgen_stats(seasons=[2024], stat_type="receiving")
                .filter(pl.col("week") > 0)
            )

        Pandas round-trip::

            ngs_pd = load_nfl_nextgen_stats(
                seasons=[2024], stat_type="passing", return_as_pandas=True
            )

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if stat_type not in _NFL_NGS_URLS:
        raise ValueError(f"stat_type must be one of {sorted(_NFL_NGS_URLS)}; got {stat_type!r}")

    season_list = _nfl_season_list(seasons, 2016)
    url = _NFL_NGS_URLS[stat_type]
    # The upstream NGS parquet is a single combined file per stat type,
    # so the read happens once and we filter by season afterwards.
    data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(url)

    if "season" in data.columns and season_list is not None:
        data = data.filter(pl.col("season").is_in(season_list))

    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# PFR advstats URL dispatch table. Keyed by (stat_type, summary_level)
# matching nflreadpy's ``load_pfr_advstats`` semantics. ``season``-level
# URLs are single combined files; ``week``-level URLs are per-season
# templates with a ``{season}`` placeholder.
_NFL_PFR_URLS = {
    ("pass", "season"): NFL_PFR_SEASON_PASS_URL,
    ("pass", "week"): NFL_PFR_WEEK_PASS_URL,
    ("rush", "season"): NFL_PFR_SEASON_RUSH_URL,
    ("rush", "week"): NFL_PFR_WEEK_RUSH_URL,
    ("rec", "season"): NFL_PFR_SEASON_REC_URL,
    ("rec", "week"): NFL_PFR_WEEK_REC_URL,
    ("def", "season"): NFL_PFR_SEASON_DEF_URL,
    ("def", "week"): NFL_PFR_WEEK_DEF_URL,
}

_NFL_PFR_STAT_TYPES = ("pass", "rush", "rec", "def")
_NFL_PFR_SUMMARY_LEVELS = ("week", "season")


@cached_loader
def load_nfl_pfr_advstats(
    seasons: List[int],
    stat_type: str = "pass",
    summary_level: str = "week",
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """Load Pro-Football Reference advanced statistics going back to 2018.

    Unified loader that consolidates the per-stat-type / per-summary-level
    PFR advstats accessors. Mirrors the API surface of nflreadpy's
    ``load_pfr_advstats`` so downstream code can swap engines without
    changing call sites.

    Args:
        seasons (list[int]): Seasons to load. For ``summary_level='week'``
            this drives the per-season parquet fan-out; for
            ``summary_level='season'`` it post-filters the combined
            parquet by the ``season`` column.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        stat_type (str): One of ``"pass"``, ``"rush"``, ``"rec"``,
            ``"def"``. Defaults to ``"pass"``.
        summary_level (str): One of ``"week"`` or ``"season"``. Defaults
            to ``"week"``.
        return_as_pandas (bool): If True, returns a pandas dataframe.
            If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing PFR advanced stats
            data for the requested ``stat_type``, ``summary_level``,
            and ``seasons``.
            ``seasons=[]`` gives an empty frame with no columns; schema'd empty
            frames come with the dtype contract.

    Raises:
        ValueError: If ``stat_type`` or ``summary_level`` are not allowed
            values, or if any season is less than 2018.

    Example:
        Weekly passing advanced stats (per-game splits)::

            from sportsdataverse.nfl import load_nfl_pfr_advstats
            pass_week = load_nfl_pfr_advstats(
                seasons=[2024], stat_type="pass", summary_level="week"
            )

        Season-level rushing summaries (one row per player per season)::

            rush_season = load_nfl_pfr_advstats(
                seasons=[2024], stat_type="rush", summary_level="season"
            )

        Defensive stats with a follow-up filter::

            import polars as pl
            def_week = (
                load_nfl_pfr_advstats(seasons=[2024], stat_type="def", summary_level="week")
                .filter(pl.col("week") <= 8)
            )

        Pandas round-trip::

            rec_pd = load_nfl_pfr_advstats(
                seasons=[2024],
                stat_type="rec",
                summary_level="season",
                return_as_pandas=True,
            )

        See Also:
            * `Pro Football Reference`_ -- upstream source for advanced stats
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _Pro Football Reference: https://www.pro-football-reference.com
        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if stat_type not in _NFL_PFR_STAT_TYPES:
        raise ValueError(f"stat_type must be one of {list(_NFL_PFR_STAT_TYPES)}; got {stat_type!r}")
    if summary_level not in _NFL_PFR_SUMMARY_LEVELS:
        raise ValueError(f"summary_level must be one of {list(_NFL_PFR_SUMMARY_LEVELS)}; got {summary_level!r}")

    url = _NFL_PFR_URLS[(stat_type, summary_level)]

    if summary_level == "season":
        # Single combined parquet per stat type — read once and filter
        # by season afterwards.
        season_list = _nfl_season_list(seasons, 2018)
        data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(url)
        if "season" in data.columns and season_list is not None:
            data = data.filter(pl.col("season").is_in(season_list))
        return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data

    # summary_level == "week": per-season parquet fan-out.
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 2018, lambda s: url.format(season=s)))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_rosters(
    seasons: List[int], return_as_pandas: bool = False, *, source: str = "nflverse"
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL season roster data for the requested seasons.

    Reads nflverse's published season-roster parquet (one row per player per
    season). nflverse's roster product is the union of three upstream tiers --
    NFL Next Gen Stats (2016+), the credentialed NFL Data Exchange (2002-2015),
    and the public NFL Shield endpoint (all seasons) -- so it carries densely
    populated cross-system identifier columns (``espn_id``, ``sportradar_id``,
    ``yahoo_id``, ``pff_id``, ``pfr_id``, ...) alongside biographical and
    depth-chart fields. This is the richest roster surface; prefer it whenever a
    network round trip to nflverse is acceptable.

    Args:
        seasons (list): Seasons to load (e.g. ``[2024]`` or ``range(2020, 2025)``).
            A single ``int`` is accepted and wrapped. 1920 is the earliest
            available season.
            ``None`` loads the current roster year (it turns on March 15), ``True`` every
            published season, and
            ``[]`` an empty frame (no request).
        source (str): Which roster release to read.
            ``"nflverse"`` (the default, also accepts ``None``) returns the
            nflverse season-roster releases described above -- the full
            multi-source product (1920+, densely populated cross-system IDs).
            ``"sportsdataverse"`` / ``"sdv"`` returns the SDV-native
            ``nfl_rosters`` release built by
            :func:`sportsdataverse.nfl.build_nfl_rosters` from the **public NFL
            Shield / ESPN** surface, with cross-system IDs and ``college``
            enriched by a best-effort join against the nflverse player master
            (:func:`sportsdataverse.nfl.load_nfl_players`, on ``gsis_id``;
            skipped if that load fails). The SDV tier is a partial build: its
            30 columns are a subset of nflverse's 36, and cross-system IDs are
            sparser pre-2016. It covers only the published seasons (rosters
            2022+). The default stays ``"nflverse"``. Any other value raises
            ``ValueError``.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe (default).

    Returns:
        pl.DataFrame: Polars dataframe of season rosters for the requested
        seasons (``pandas.DataFrame`` when ``return_as_pandas=True``).
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season precedes the earliest
            available season (1920).
        ValueError: If ``source`` is not one of ``"nflverse"``, ``None``,
            ``"sportsdataverse"``, or ``"sdv"``.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_rosters
            rosters = load_nfl_rosters(seasons=[2024])

        Multi-season range::

            rosters = load_nfl_rosters(seasons=range(2020, 2025))

        Filter to a single team::

            import polars as pl
            kc = load_nfl_rosters(seasons=[2024]).filter(pl.col("team") == "KC")

        SDV-native rosters (public Shield/ESPN build; published seasons 2022+;
        30-column subset of nflverse, sparser cross-IDs pre-2016)::

            rosters_sdv = load_nfl_rosters(seasons=[2023], source="sdv")
            rosters_sdv.select(["season", "team", "full_name", "gsis_id"]).head()

        See Also:
            * :func:`sportsdataverse.nfl.build_nfl_rosters` -- SDV-native rosters
              built from the public NFL Shield API, cross-system IDs joined from
              the nflverse player master (partial)
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if source in ("nflverse", None):
        base_url = NFL_ROSTER_URL
    elif source in ("sportsdataverse", "sdv"):
        base_url = NFL_SDV_ROSTER_URL
    else:
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 1920, lambda s: base_url.format(season=s), roster=True))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_weekly_rosters(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL weekly roster data for the requested seasons.

    Reads nflverse's published weekly-roster parquet (one row per player per
    team per week), so the roster snapshot reflects mid-season transactions
    (signings, releases, IR moves) rather than a single season-end view. Like
    :func:`load_nfl_rosters` it is sourced from nflverse's full multi-tier
    roster product and carries densely populated cross-system identifier columns
    plus a ``week`` / ``game_type`` pair identifying each snapshot.

    Unlike :func:`load_nfl_rosters` and :func:`load_nfl_players`, this loader has
    **no SDV-native (``source="sdv"``) tier**: the SDV roster build
    (:func:`build_nfl_rosters`) is season-only, and weekly snapshots require the
    credential-gated NFL Data Exchange that the public build cannot reach.

    Args:
        seasons (list): Seasons to load (e.g. ``[2024]`` or ``range(2022, 2025)``).
            A single ``int`` is accepted and wrapped. 2002 is the earliest
            available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe (default).

    Returns:
        pl.DataFrame: Polars dataframe of weekly rosters for the requested
        seasons (``pandas.DataFrame`` when ``return_as_pandas=True``).
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season precedes the earliest
            available season (2002).

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_weekly_rosters
            weekly = load_nfl_weekly_rosters(seasons=[2024])

        Multi-season range with a follow-up week filter::

            import polars as pl
            wk1 = (
                load_nfl_weekly_rosters(seasons=range(2022, 2025))
                .filter(pl.col("week") == 1)
            )

        See Also:
            * :func:`sportsdataverse.nfl.load_nfl_rosters` -- season-level rosters
            * :func:`sportsdataverse.nfl.build_nfl_rosters` -- SDV-native rosters
              built from the public NFL Shield API plus an nflverse player-master
              join (season-level)
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 2002, lambda s: NFL_WEEKLY_ROSTER_URL.format(season=s)))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_teams(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL team ID information and logos

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing teams available.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_teams
            teams = load_nfl_teams()
            teams.shape

        Pandas round-trip::

            teams_pd = load_nfl_teams(return_as_pandas=True)
            teams_pd[["team_abbr", "team_name", "team_conf", "team_division"]].head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = _fetch_csv(NFL_TEAM_LOGO_URL)
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_players(return_as_pandas: bool = False, *, source: str = "nflverse") -> pl.DataFrame | _pd.DataFrame:
    """Load the nflverse NFL player-identity master.

    Reads nflverse's published ``players.parquet`` — a one-row-per-player
    identity master that is the union of **seven** upstream systems (GSIS, ESPN,
    NGS roster, Pro-Football-Reference, OverTheCap, PFF, and the Sleeper / Yahoo
    cross-walk). It is the canonical source for cross-system identifier
    columns (``gsis_id``, ``espn_id``, ``pfr_id``, ``pff_id``, ``otc_id``,
    ``smart_id``, ``esb_id``, ``nfl_id``) plus name, position, physical, draft,
    and status fields.

    This is the **full identity master**. For an SDV-native, public-source-only
    alternative that does not depend on the nflverse release, see
    :func:`sportsdataverse.nfl.build_nfl_players` (ESPN-athletes tier only) and
    :func:`sportsdataverse.nfl.nfl_players_crosswalk` (a thin ID-only slice of
    this same parquet).

    Args:
        source (str): Which player-master release to read.
            ``"nflverse"`` (the default, also accepts ``None``) returns the
            nflverse seven-system ``players.parquet`` identity master described
            above. ``"sportsdataverse"`` / ``"sdv"`` returns the SDV-native
            ``nfl_players`` release built by
            :func:`sportsdataverse.nfl.build_nfl_players` from the **public NFL
            Shield / ESPN-athletes** surface, with ``gsis_id`` and the other
            cross-system IDs enriched by a best-effort join against the nflverse
            player master. The SDV tier is a partial
            build: its columns are a subset of nflverse's and cross-system IDs
            are sparser (notably pre-2016), though ``espn_id`` is populated. The
            default stays ``"nflverse"``. Any other value raises ``ValueError``.
        return_as_pandas (bool): If ``True``, return a ``pandas.DataFrame``;
            otherwise a ``polars.DataFrame`` (default).

    Returns:
        pl.DataFrame: One-row-per-player identity master. ``return_as_pandas``
        narrows the return to a ``pandas.DataFrame``.

    Raises:
        ValueError: If ``source`` is not one of ``"nflverse"``, ``None``,
            ``"sportsdataverse"``, or ``"sdv"``.
        Exception: Propagates any network / parquet-read error from the
            underlying ``pl.read_parquet`` against the release URL.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_players
            players = load_nfl_players()
            print(players.shape)

        Pandas round-trip::

            players_pd = load_nfl_players(return_as_pandas=True)
            players_pd.head()

        SDV-native player master (public Shield/ESPN-athletes build; subset of
        nflverse columns, sparser cross-IDs)::

            players_sdv = load_nfl_players(source="sdv")
            players_sdv.select(["display_name", "position", "espn_id"]).head()

        Pipeline next step (one line)::

            import polars as pl
            load_nfl_players().select(["gsis_id", "display_name", "position"]).head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings (load_players)

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if source in ("nflverse", None):
        url = NFL_PLAYER_URL
    elif source in ("sportsdataverse", "sdv"):
        url = NFL_SDV_PLAYER_URL
    else:
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")
    return (
        _fetch_release_parquet(url).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(url)
    )


@cached_loader
def load_nfl_snap_counts(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL snap counts data for selected seasons

    Args:
        seasons (list): Used to define different seasons. 2012 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing snap counts available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_snap_counts
            snaps = load_nfl_snap_counts(seasons=[2024])

        Multi-season range with offense-only filter::

            import polars as pl
            offense = (
                load_nfl_snap_counts(seasons=range(2022, 2025))
                .filter(pl.col("offense_snaps") > 0)
            )

        See Also:
            * `Pro Football Reference`_ -- upstream snap-count source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _Pro Football Reference: https://www.pro-football-reference.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 2012, lambda s: NFL_SNAP_COUNTS_URL.format(season=s)))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_pbp_participation(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL play-by-play participation data for selected seasons

    Args:
        seasons (list): Used to define different seasons. 2016 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing play-by-play participation data available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_pbp_participation
            participation = load_nfl_pbp_participation(seasons=[2022])

        Multi-season range::

            participation = load_nfl_pbp_participation(seasons=range(2018, 2023))

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    frames = _fetch_nfl_seasons(seasons, 2016, lambda s: NFL_PBP_PARTICIPATION_URL.format(season=s))
    # play_id is a join key against load_nfl_pbp, and the release parquets
    # ship it as Int32 through 2022 then Float64 from 2023. Pin it to the
    # pbp dtype HERE rather than letting the diagonal_relaxed supertype
    # rule decide -- otherwise the column's dtype depends on which seasons
    # happen to be in the span, and a pre-2023-only load won't join.
    frames = [f.with_columns(pl.col("play_id").cast(pl.Float64)) if "play_id" in f.columns else f for f in frames]
    data = _concat_seasons(frames)
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_injuries(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL injuries data for selected seasons

    Args:
        seasons (list): Used to define different seasons. 2009 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing injuries data available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_injuries
            injuries = load_nfl_injuries(seasons=[2024])

        Multi-season range with team filter::

            import polars as pl
            sf_injuries = (
                load_nfl_injuries(seasons=range(2020, 2025))
                .filter(pl.col("team") == "SF")
            )

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 2009, lambda s: NFL_INJURIES_URL.format(season=s)))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_depth_charts(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL Depth Chart data for selected seasons

    Args:
        seasons (list): Used to define different seasons. 2001 is the earliest available season.
            ``None`` loads the current roster year (it turns on March 15), ``True`` every
            published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing depth chart data available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_depth_charts
            depth = load_nfl_depth_charts(seasons=[2024])

        Multi-season range::

            depth = load_nfl_depth_charts(seasons=range(2020, 2025))

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    data = _concat_seasons(
        _fetch_nfl_seasons(seasons, 2001, lambda s: NFL_DEPTH_CHARTS_URL.format(season=s), roster=True)
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_contracts(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL Historical contracts information

    One row per contract, as nflverse publishes it. ``season_history`` and ``contract_history`` hold the player's
    whole career and repeat on each of their rows, so exploding them counts every season once per contract. Use
    ``load_nfl_contract_seasons`` or ``load_nfl_contract_history`` for those tables.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing historical contracts available. The data is Over The Cap's,
        collected by nflverse, and Over The Cap's terms do not allow commercial use.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_contracts
            contracts = load_nfl_contracts()
            contracts.shape

        Pandas round-trip with sort by APY::

            contracts_pd = load_nfl_contracts(return_as_pandas=True)
            contracts_pd.sort_values("apy", ascending=False).head()

        See Also:
            * `Over The Cap`_ -- upstream contracts source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _Over The Cap: https://overthecap.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    return (
        _fetch_release_parquet(NFL_CONTRACTS_URL).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(NFL_CONTRACTS_URL)
    )


@cached_loader
def load_nfl_combine(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL Combine information

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing NFL combine data available.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_combine
            combine = load_nfl_combine()
            combine.shape

        Filter by draft year and position::

            import polars as pl
            qbs_2024 = (
                load_nfl_combine()
                .filter((pl.col("season") == 2024) & (pl.col("pos") == "QB"))
            )

        See Also:
            * `Pro Football Reference`_ -- upstream combine source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _Pro Football Reference: https://www.pro-football-reference.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    return (
        _fetch_release_parquet(NFL_COMBINE_URL).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(NFL_COMBINE_URL)
    )


@cached_loader
def load_nfl_draft_picks(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL Draft picks information

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing NFL Draft picks data available.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_draft_picks
            picks = load_nfl_draft_picks()
            picks.shape

        Filter to a single year and round::

            import polars as pl
            r1_2024 = (
                load_nfl_draft_picks()
                .filter((pl.col("season") == 2024) & (pl.col("round") == 1))
            )

        See Also:
            * `Pro Football Reference`_ -- upstream draft source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _Pro Football Reference: https://www.pro-football-reference.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    return (
        _fetch_release_parquet(NFL_DRAFT_PICKS_URL).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(NFL_DRAFT_PICKS_URL)
    )


@cached_loader
def load_nfl_officials(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL Officials information

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing officials available.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_officials
            officials = load_nfl_officials()
            officials.shape

        Pandas round-trip::

            officials_pd = load_nfl_officials(return_as_pandas=True)
            officials_pd.head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    return (
        _fetch_release_parquet(NFL_OFFICIALS_URL).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(NFL_OFFICIALS_URL)
    )


@cached_loader
def load_nfl_team_stats(
    seasons: List[int], summary_level: str = "week", return_as_pandas: bool = False, *, source: str = "nflverse"
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL team stats data going back to 1999

    Args:
        seasons (list): Used to define different seasons. 1999 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        summary_level (str): Aggregation level. One of "week", "reg", "post", "reg+post". Defaults to "week".
            Ignored when ``source`` is the SDV-native release (a single week-level
            parquet covering all seasons; filter post-load).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.
        source (str): Which team-stats release to read. ``"nflverse"`` (the
            default) reads the per-season nflverse ``stats_team`` releases.
            ``"sportsdataverse"`` / ``"sdv"`` reads the SDV-native
            ``nfl_team_stats`` release (a single combined week-level parquet,
            built by :func:`sportsdataverse.nfl.build_nfl_team_stats` from the
            SDV play-by-play and filtered to the requested seasons post-load).

    Returns:
        pl.DataFrame: Polars dataframe containing team stats available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        ValueError: If `season` is less than 1999, if `summary_level` is not one of the
            allowed values, or if ``source`` is not one of ``"nflverse"``, ``None``,
            ``"sportsdataverse"``, or ``"sdv"``.

    Example:
        Weekly team stats (default)::

            from sportsdataverse.nfl import load_nfl_team_stats
            weekly = load_nfl_team_stats(seasons=[2024])

        Regular-season-only team stats::

            reg = load_nfl_team_stats(seasons=[2024], summary_level="reg")

        SDV-native team stats (built from SDV play-by-play)::

            sdv = load_nfl_team_stats(seasons=[2024], source="sdv")

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if source in ("sportsdataverse", "sdv"):
        season_list = _nfl_season_list(seasons, 1999)
        data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(NFL_SDV_TEAM_STATS_URL)
        if "season" in data.columns and season_list is not None:
            data = data.filter(pl.col("season").is_in(season_list))
        return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data

    if source not in ("nflverse", None):
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")

    if summary_level not in ("week", "reg", "post", "reg+post"):
        raise ValueError("summary_level must be one of 'week', 'reg', 'post', 'reg+post'")

    level_str = summary_level.replace("+", "")  # "reg+post" -> "regpost"

    data = _concat_seasons(
        _fetch_nfl_seasons(seasons, 1999, lambda s: NFL_TEAM_STATS_URL.format(level=level_str, season=s))
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_ftn_charting(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL FTN charting data going back to 2022

    Args:
        seasons (list): Used to define different seasons. 2022 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing FTN charting data available for the requested seasons.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        ValueError: If `season` is less than 2022.

    Example:
        Single season::

            from sportsdataverse.nfl import load_nfl_ftn_charting
            charting = load_nfl_ftn_charting(seasons=[2024])

        Multi-season range::

            charting = load_nfl_ftn_charting(seasons=range(2022, 2025))

        Filter to plays with motion::

            import polars as pl
            motion_plays = (
                load_nfl_ftn_charting(seasons=[2024])
                .filter(pl.col("is_motion") == 1)
            )

        See Also:
            * `FTN Network`_ -- upstream charting source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _FTN Network: https://ftnfantasy.com
        .. _nflverse: https://nflverse.nflverse.com
    """
    data = _concat_seasons(_fetch_nfl_seasons(seasons, 2022, lambda s: NFL_FTN_CHARTING_URL.format(season=s)))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_trades(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL trades data

    The file is nflverse's, and it can lag: on December 30, 2026 its newest trade was from April 17, 2026. ESPN's
    transactions (``espn_nfl_transactions``) list later ones as text, without player ids or the picks as columns.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing NFL trade information.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_trades
            trades = load_nfl_trades()
            trades.shape

        Filter to a single season::

            import polars as pl
            trades_2024 = load_nfl_trades().filter(pl.col("season") == 2024)

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    return (
        _fetch_release_parquet(NFL_TRADES_URL).to_pandas(use_pyarrow_extension_array=True)
        if return_as_pandas
        else _fetch_release_parquet(NFL_TRADES_URL)
    )


# DynastyProcess ships a CSV, so an unpinned id takes whatever dtype the current
# rows infer to (fantasypros_id / pff_id / nfl_id flipped Utf8 -> Int64 when
# upstream happened to ship only numeric values). Every id is pinned Utf8: that
# is how upstream's own db_playerids.rds stores all 20, it keeps zero-padded MFL
# ids ("0156") intact, it matches the Utf8 ids of the roster / players schemas
# these join against, and unlike an Int64 pin it cannot raise on a text value.
# Ids are read straight from the CSV text, never via a float.
_FF_PLAYERIDS_ID_DTYPES = {
    col: pl.Utf8
    for col in (
        "mfl_id",
        "sportradar_id",
        "fantasypros_id",
        "gsis_id",
        "pff_id",
        "sleeper_id",
        "nfl_id",
        "espn_id",
        "yahoo_id",
        "fleaflicker_id",
        "cbs_id",
        "pfr_id",
        "cfbref_id",
        "rotowire_id",
        "rotoworld_id",
        "ktc_id",
        "stats_id",
        "stats_global_id",
        "fantasy_data_id",
        "swish_id",
    )
}


@cached_loader
def load_nfl_ff_playerids(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load fantasy football player IDs from DynastyProcess.com

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing fantasy football player ID mappings across platforms.

    Note:
        Every ``*_id`` column is ``Utf8``, pinned at read time rather than
        inferred from the rows upstream currently ships. Zero-padded ids such
        as ``mfl_id`` ``"0156"`` keep their padding, and the ids join directly
        to the ``Utf8`` ids of ``build_nfl_rosters`` and ``build_nfl_players``.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_ff_playerids
            ids = load_nfl_ff_playerids()
            ids.shape

        Filter to active QBs::

            import polars as pl
            qbs = (
                load_nfl_ff_playerids()
                .filter((pl.col("position") == "QB") & (pl.col("status") == "ACT"))
            )

        See Also:
            * `DynastyProcess`_ -- upstream ID-mapping project
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _DynastyProcess: https://github.com/dynastyprocess
        .. _nflverse: https://nflverse.nflverse.com
    """
    data = _fetch_csv(
        NFL_FF_PLAYERIDS_URL,
        null_values=["NA", "NULL", ""],
        schema_overrides=_FF_PLAYERIDS_ID_DTYPES,
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# Same inference hazard as _FF_PLAYERIDS_ID_DTYPES, per CSV. The FantasyPros id
# (``id`` in the draft file, ``fantasypros_id`` in the weekly one) is the key
# that joins to load_nfl_ff_playerids' fantasypros_id, so it shares its Utf8.
_FF_RANKINGS_ID_DTYPES = {
    "draft": {"id": pl.Utf8, "sportsdata_id": pl.Utf8, "yahoo_id": pl.Utf8, "cbs_id": pl.Utf8},
    "week": {"fantasypros_id": pl.Utf8, "player_opponent_id": pl.Utf8},
}


@cached_loader
def load_nfl_ff_rankings(
    type: str = "draft",
    kind: str | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """Load fantasy football rankings and projections

    Args:
        type (str): Type of rankings to load. One of ``"draft"`` (current draft
            rankings), ``"week"`` (weekly rankings), or ``"all"`` (full historical
            rankings). Defaults to ``"draft"``. Kept for nflreadpy parity since
            its parameter is also called ``type``; the forward-going preferred
            name is ``kind``.
        kind (str): Preferred parameter name. Same semantics and allowed values
            as ``type``. If both are supplied, ``kind`` wins. If neither is
            supplied, defaults to ``"draft"`` via ``type``.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing fantasy football rankings data.

    Raises:
        ValueError: If the resolved value is not one of the allowed values.

    Note:
        Available as the alias ``sportsdataverse.nfl.load_ff_rankings`` for
        nflreadpy parity.

        Id columns are ``Utf8`` in every kind (pinned at read time for the
        CSV-backed ``"draft"`` and ``"week"``). The FantasyPros id (``id`` for ``"draft"``/``"all"``,
        ``fantasypros_id`` for ``"week"``) joins directly to
        ``load_nfl_ff_playerids``' ``fantasypros_id``.

    Example:
        Preferred ``kind=`` parameter::

            from sportsdataverse.nfl import load_nfl_ff_rankings
            draft = load_nfl_ff_rankings(kind="draft")

        Weekly rankings::

            weekly = load_nfl_ff_rankings(kind="week")

        Full historical rankings (parquet)::

            history = load_nfl_ff_rankings(kind="all")

        nflreadpy-parity ``type=`` parameter (still supported)::

            draft = load_nfl_ff_rankings(type="draft")

        See Also:
            * `DynastyProcess`_ -- upstream rankings source
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _DynastyProcess: https://github.com/dynastyprocess
        .. _nflverse: https://nflverse.nflverse.com
    """
    effective = kind if kind is not None else type
    if effective not in ("draft", "week", "all"):
        raise ValueError("type/kind must be one of 'draft', 'week', 'all'")

    if effective == "draft":
        data = _fetch_csv(
            NFL_FF_RANKINGS_DRAFT_URL,
            null_values=["NA", "NULL", ""],
            infer_schema_length=None,  # a column empty in the first 100 rows would otherwise read as String
            schema_overrides=_FF_RANKINGS_ID_DTYPES["draft"],
        )
    elif effective == "week":
        data = _fetch_csv(
            NFL_FF_RANKINGS_WEEK_URL,
            null_values=["NA", "NULL", ""],
            infer_schema_length=None,  # a column empty in the first 100 rows would otherwise read as String
            schema_overrides=_FF_RANKINGS_ID_DTYPES["week"],
        )
    else:  # all
        data = _fetch_release_parquet(NFL_FF_RANKINGS_ALL_URL)

    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_ff_opportunity(
    seasons: List[int],
    stat_type: str = "weekly",
    model_version: str = "latest",
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """Load NFL fantasy football opportunity data from ffverse/ffopportunity

    Args:
        seasons (list): Used to define different seasons. 2006 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        stat_type (str): One of "weekly", "pbp_pass", "pbp_rush". Defaults to "weekly".
        model_version (str): One of "latest", "v1.0.0". Defaults to "latest".
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing fantasy football opportunity data
            for the requested seasons.
            ``seasons=[]`` gives an empty frame with no columns; schema'd empty
            frames come with the dtype contract.

    Raises:
        ValueError: If `season` is less than 2006, or if `stat_type` / `model_version`
            are not allowed values.

    Example:
        Weekly opportunity stats (default)::

            from sportsdataverse.nfl import load_nfl_ff_opportunity
            weekly = load_nfl_ff_opportunity(seasons=[2024])

        Pass play-by-play opportunity stats::

            pbp_pass = load_nfl_ff_opportunity(seasons=[2024], stat_type="pbp_pass")

        Rush play-by-play opportunity stats with pinned model version::

            pbp_rush = load_nfl_ff_opportunity(
                seasons=[2024], stat_type="pbp_rush", model_version="v1.0.0"
            )

        See Also:
            * `ffopportunity`_ -- upstream opportunity model
            * `nflverse`_ -- full data ecosystem (R + Python)

        .. _ffopportunity: https://github.com/ffverse/ffopportunity
        .. _nflverse: https://nflverse.nflverse.com
    """
    if stat_type not in ("weekly", "pbp_pass", "pbp_rush"):
        raise ValueError("stat_type must be one of 'weekly', 'pbp_pass', 'pbp_rush'")
    if model_version not in ("latest", "v1.0.0"):
        raise ValueError("model_version must be one of 'latest', 'v1.0.0'")

    data = _concat_seasons(
        _fetch_nfl_seasons(
            seasons,
            2006,
            lambda s: NFL_FF_OPPORTUNITY_URL.format(model_version=model_version, stat_type=stat_type, season=s),
        )
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_espn_qbr(
    seasons: List[int],
    summary_type: str = "season",
    return_as_pandas: bool = False,
    *,
    source: str = "nflverse",
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN Total QBR (Quarterback Rating) data going back to 2006.

    Mirrors nflreadpy / nflreadr ``load_espn_qbr`` -- the lone nflreadpy dataset
    that previously had no sdv-py loader. ESPN publishes Total QBR only from 2006
    onward, so 2006 is the earliest available season (unlike the 1999 floor on
    play-by-play). nflverse republishes ESPN's QBR through the ``espn_data``
    release as two combined files (one per ``summary_type``), each covering all
    seasons; this loader reads the requested file once and post-filters by
    ``season`` (the same access pattern as :func:`load_nfl_schedule`).

    Args:
        seasons (list): Seasons to return. 2006 is the earliest available season.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        summary_type (str): Aggregation level. ``"season"`` (default) returns one
            row per quarterback-season; ``"week"`` returns one row per
            quarterback-game. Any other value raises ``ValueError``.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.
        source (str): Which QBR release to read. ``"nflverse"`` (the default,
            also accepts ``None``) returns the nflverse ``espn_data`` release.
            ``"sportsdataverse"`` / ``"sdv"`` returns the SDV-native
            ``nfl_espn_qbr`` release (built by ``nfl-data`` from ESPN's QBR web
            endpoint -- the same source nflverse's espnscrapeR uses). Any other
            value raises ``ValueError``.

    Returns:
        pl.DataFrame: Polars dataframe containing ESPN Total QBR for the requested
            seasons, summarized per ``summary_type``.
            ``seasons=[]`` gives an empty frame with no columns; schema'd empty
            frames come with the dtype contract.

    Raises:
        ValueError: If ``summary_type`` is not ``"season"`` / ``"week"``, or if
            ``source`` is not one of ``"nflverse"``, ``None``,
            ``"sportsdataverse"``, or ``"sdv"``.
        SeasonNotFoundError: If any requested season is before 2006.

    Note:
        ``source="sdv"`` reads the ``nfl_espn_qbr`` release, which ``nfl-data``
        publishes as part of the CFB<->NFL dataset-parity backlog. Until that
        release exists the default ``source="nflverse"`` is the working path.

    Example:
        Season-level QBR (default)::

            from sportsdataverse.nfl import load_nfl_espn_qbr
            qbr = load_nfl_espn_qbr(seasons=[2024])
            qbr.shape

        Week-level QBR::

            qbr_week = load_nfl_espn_qbr(seasons=[2024], summary_type="week")

        Multi-season range::

            qbr = load_nfl_espn_qbr(seasons=range(2020, 2025))

        Pandas round-trip::

            qbr_pd = load_nfl_espn_qbr(seasons=[2024], return_as_pandas=True)
            qbr_pd[["season", "team_abb", "qbr_total"]].head()

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflreadpy`_ -- direct nflverse Python bindings

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if summary_type not in ("season", "week"):
        raise ValueError(f"Invalid summary_type {summary_type!r}; expected 'season' or 'week'.")
    if source in ("nflverse", None):
        url = NFL_ESPN_QBR_SEASON_URL if summary_type == "season" else NFL_ESPN_QBR_WEEK_URL
    elif source in ("sportsdataverse", "sdv"):
        url = NFL_SDV_ESPN_QBR_SEASON_URL if summary_type == "season" else NFL_SDV_ESPN_QBR_WEEK_URL
    else:
        raise ValueError(f"Invalid source {source!r}; expected one of 'nflverse', None, 'sportsdataverse', or 'sdv'.")

    season_list = _nfl_season_list(seasons, 2006)
    # The espn_data release ships ONE combined parquet per summary_type (all
    # seasons, 2006-present). Read once and post-filter by season.
    data = pl.DataFrame() if season_list == [] else _fetch_release_parquet(url)
    if "season" in data.columns and season_list is not None:
        data = data.filter(pl.col("season").is_in(season_list))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_ratings_weekly(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load per-week as-of vintages of the SDV NFL ratings spine (1999+).

    SDV-native dataset (no nflreadpy equivalent), built by nfl-data's
    ``nfl_ratings_weekly`` job: for each week ``W`` the ratings spine
    (:func:`sportsdataverse.nfl.nfl_ratings`) is refit as of week ``W``'s
    FIRST kickoff. A row with ``as_of_week = W`` therefore contains ONLY
    information from games strictly before week ``W`` — STRICTLY EXCLUSIVE
    semantics, safe to join onto week-``W`` games with no leakage (contrast
    the CFB ``through_week`` convention, which is inclusive of its week).

    Args:
        seasons (List[int]): Seasons to load (1999 through the current season).
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per ``(season, as_of_week, team_id)`` — the
        ``nfl_ratings`` columns (``adj_off_epa`` / ``adj_def_epa`` /
        ``adj_st_epa`` / ``adj_net``, ranks, ``net_z``, ``games``) plus
        ``as_of_week`` (Int32). Weeks run 2-21 (2-22 from the 2021
        18-game era); week 1 has no prior games and emits no vintage.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_ratings_weekly
            vintages = load_nfl_ratings_weekly(seasons=[2024])
            print(vintages.shape)

        Leak-free join for week-10 games::

            import polars as pl
            wk10 = load_nfl_ratings_weekly(seasons=[2024]).filter(pl.col("as_of_week") == 10)

        See Also:
            * `nflverse`_ -- companion data ecosystem for the NFL
            * `nflfastR`_ -- R sister package for NFL play-by-play

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflfastR: https://www.nflfastr.com
    """
    data = _concat_seasons(
        _fetch_nfl_seasons(seasons, 1999, lambda s: NFL_RATINGS_WEEKLY_URL.format(season=s), progress=False)
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_percentiles(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV NFL team-game percentile ladder (1999+).

    SDV-native dataset (no nflreadpy equivalent), built by nfl-data's stage 06
    (``nfl_team_summaries``) and the NFL twin of
    :func:`sportsdataverse.cfb.load_cfb_percentiles`: for each season, the value of
    every per-game Binion box metric at each percentile 1-99 of that season's
    regular-season team-games. Game on Paper ranks a game's box-score cells
    against it. Rush metrics count a QB scramble as a carry, as sdv-py's box
    score does.

    Args:
        seasons (List[int]): Seasons to load (1999 through the current season).
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per ``(season, pctile)``: ``pctile`` (0.01-0.99),
        each metric's value at that percentile (``EPAplay``, ``success``,
        ``play_stuffed``, ``run_stopped``, ``power_success`` ...) and ``season``.
        ``power_success`` is cut only over team-games with 2+ power attempts.
        ``seasons=[]`` gives an empty frame with no columns.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_percentiles
            ladder = load_nfl_percentiles(seasons=[2024])
            print(ladder.shape)

        The median run-stop rate::

            import polars as pl
            ladder.filter(pl.col("pctile") == 0.5).select("season", "run_stopped")

        See Also:
            * `nflverse`_ -- companion data ecosystem for the NFL
            * `nflfastR`_ -- R sister package for NFL play-by-play

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflfastR: https://www.nflfastr.com
    """
    data = _concat_seasons(
        _fetch_nfl_seasons(seasons, 1999, lambda s: NFL_PERCENTILES_URL.format(season=s), progress=False)
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# SDV-native Next Gen Stats (nfl-ngs-data): dataset -> (release tag, asset stem,
# first season with data). Floors were MEASURED on the live release after the
# 2026-09-09 backfill, not taken from the API probe -- the tracking era starts
# 2016, but schedules/gamecenter passers reach 2009, teams 2013, and the other
# two gamecenter tables 2015. Stems are not all derivable from the tag
# (schedules publishes ``ngs_schedule_{season}``), which is why this is a table.
_NFL_NGS_DATASETS: dict = {
    "schedules": ("nfl_ngs_schedules", "ngs_schedule", 2009),
    "teams": ("nfl_ngs_teams", "ngs_teams", 2013),
    "passing": ("nfl_ngs_passing", "ngs_passing", 2016),
    "rushing": ("nfl_ngs_rushing", "ngs_rushing", 2016),
    "receiving": ("nfl_ngs_receiving", "ngs_receiving", 2016),
    "statboard_leaders": ("nfl_ngs_statboard_leaders", "ngs_statboard_leaders", 2016),
    "leaders": ("nfl_ngs_leaders", "ngs_leaders", 2016),
    "gamecenter_passers": ("nfl_ngs_gamecenter_passers", "ngs_gamecenter_passers", 2009),
    "gamecenter_rushers": ("nfl_ngs_gamecenter_rushers", "ngs_gamecenter_rushers", 2015),
    "gamecenter_receivers": ("nfl_ngs_gamecenter_receivers", "ngs_gamecenter_receivers", 2015),
    "gamecenter_pass_rushers": ("nfl_ngs_gamecenter_pass_rushers", "ngs_gamecenter_pass_rushers", 2016),
    "gamecenter_leaders": ("nfl_ngs_gamecenter_leaders", "ngs_gamecenter_leaders", 2016),
    # Highlight plays -- the only plays NGS serves player tracking and
    # participation for (added 2026-09-14). The weekly highlight list that
    # enumerates them answers nothing before 2018.
    "highlights": ("nfl_ngs_highlights", "ngs_highlights", 2018),
    "highlight_participation": ("nfl_ngs_highlight_participation", "ngs_highlight_participation", 2018),
    "highlight_events": ("nfl_ngs_highlight_events", "ngs_highlight_events", 2018),
    "highlight_tracking": ("nfl_ngs_highlight_tracking", "ngs_highlight_tracking", 2018),
}


@cached_loader
def load_nfl_ngs(
    seasons: List[int], dataset: str = "passing", return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load the SDV-native NFL Next Gen Stats datasets (``nfl_ngs_*`` releases).

    Built by ``nfl-ngs-data`` from ``nfl-ngs-raw``'s scrape of the public
    ``nextgenstats.nfl.com/api`` (no auth). This is a DIFFERENT source from
    :func:`load_nfl_nextgen_stats`, which reads nflverse's republished
    ``statboard/`` parquet: that one carries the three passing/rushing/receiving
    season-and-week leaderboards only, under expanded column names
    (``avg_time_to_throw``). This loader carries the whole 16-dataset surface
    under NGS's own snake_cased field names (``avg_time_to_throw`` too for the
    statboards, but ``completion_probability`` / ``rush_yards_over_expected`` /
    ``max_speed`` on the leaderboards, ``play_game_id`` / ``play_play_id`` as
    play-level join keys). Reach for :func:`load_nfl_nextgen_stats` when the
    three statboards are all you need; reach for this for everything else --
    including player-tracking coordinates for NGS highlight plays.

    Datasets (``dataset=``), their release tag, and the first season with data:

    ==========================  =================================  =====
    dataset                     tag                                floor
    ==========================  =================================  =====
    ``schedules``               ``nfl_ngs_schedules``              2009
    ``teams``                   ``nfl_ngs_teams``                  2013
    ``passing``                 ``nfl_ngs_passing``                2016
    ``rushing``                 ``nfl_ngs_rushing``                2016
    ``receiving``               ``nfl_ngs_receiving``              2016
    ``statboard_leaders``       ``nfl_ngs_statboard_leaders``      2016
    ``leaders``                 ``nfl_ngs_leaders``                2016
    ``gamecenter_passers``      ``nfl_ngs_gamecenter_passers``     2009
    ``gamecenter_rushers``      ``nfl_ngs_gamecenter_rushers``     2015
    ``gamecenter_receivers``    ``nfl_ngs_gamecenter_receivers``   2015
    ``gamecenter_pass_rushers`` ``nfl_ngs_gamecenter_pass_rushers`` 2016
    ``gamecenter_leaders``      ``nfl_ngs_gamecenter_leaders``     2016
    ``highlights``              ``nfl_ngs_highlights``             2018
    ``highlight_participation`` ``nfl_ngs_highlight_participation`` 2018
    ``highlight_events``        ``nfl_ngs_highlight_events``       2018
    ``highlight_tracking``      ``nfl_ngs_highlight_tracking``     2018
    ==========================  =================================  =====

    The three statboards are one row per player x ``season_type`` x ``week``,
    where ``week = 0`` with ``scope = "season"`` is the season aggregate.
    ``leaders`` unions all seven NGS leaderboard families (completion / ERY /
    YAC expectation, distance, speed, time-to-sack) in one long table keyed by
    ``leaderboard`` / ``scope`` / ``season_type`` / ``week`` / ``rank``. The
    ``gamecenter_*`` tables are per game x side (x rank).

    The four ``highlight*`` datasets cover only plays NGS tagged as highlights
    (~140-160 per regular-season week): NGS serves tracking for those plays
    and denies it for every other play. ``highlights`` is one row per play;
    ``highlight_participation`` one row per player on the field, with NGS role
    flags (``was_running_route``, ``was_blitzing``, ``is_lined_up_as_qb``);
    ``highlight_tracking`` one row per player or ball (``side`` = ``home`` /
    ``away`` / ``ball``) per ~10 Hz frame, ``x``/``y`` in yards; and
    ``highlight_events`` one row per play event (``ball_snap``,
    ``pass_forward``, ``tackle``, ...). ``frame_id`` is shared by tracking and
    events, so an event joins to the frame it happened in on
    ``game_id`` / ``play_id`` / ``frame_id``. ``highlight_tracking`` is large:
    roughly 18M rows and ~85 MB per season.

    Args:
        seasons (List[int]): Seasons to load, as the STARTING calendar year
            (2025 = the 2025-26 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        dataset (str): One of the 16 keys above. Defaults to ``"passing"``.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: The requested dataset for the requested seasons, unioned
        with ``diagonal_relaxed`` (per-season schemas may add columns).
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        ValueError: If ``dataset`` is not one of the 16 keys.
        SeasonNotFoundError: If a requested season is below that dataset's floor.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_ngs
            ngs = load_nfl_ngs(seasons=[2024], dataset="passing")
            print(ngs.shape)

        Season aggregates only (drop the weekly rows)::

            import polars as pl
            season_totals = load_nfl_ngs(seasons=[2024]).filter(pl.col("scope") == "season")

        The completion-probability leaderboard, joinable to play-by-play on
        ``play_game_id`` / ``play_play_id``::

            cp = load_nfl_ngs(seasons=[2024], dataset="leaders").filter(
                pl.col("leaderboard") == "completion"
            )

        Player positions at the snap of every 2024 highlight play::

            events = load_nfl_ngs(seasons=[2024], dataset="highlight_events")
            tracking = load_nfl_ngs(seasons=[2024], dataset="highlight_tracking")
            snaps = events.filter(pl.col("event") == "ball_snap").select(
                ["game_id", "play_id", "frame_id"]
            )
            at_snap = tracking.join(snaps, on=["game_id", "play_id", "frame_id"])

        See Also:
            * :func:`load_nfl_nextgen_stats` -- nflverse's republished statboards
            * `nfl-ngs-data`_ -- the producer repo (dataset docs + build)

        .. _nfl-ngs-data: https://github.com/sportsdataverse/nfl-ngs-data
    """
    if dataset not in _NFL_NGS_DATASETS:
        raise ValueError(f"dataset must be one of {sorted(_NFL_NGS_DATASETS)}; got {dataset!r}")
    tag, stem, floor = _NFL_NGS_DATASETS[dataset]
    data = _concat_seasons(
        _fetch_nfl_seasons(
            seasons, floor, lambda s: NFL_NGS_SDV_URL.format(tag=tag, stem=stem, season=s), progress=False
        )
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# ---------------------------------------------------------------------------
# ESPN usage leaderboards + team / coach tendencies (espn_nfl_* releases)
# ---------------------------------------------------------------------------
# Built by ``nfl-data`` from the released ``espn_nfl_pbp`` plays with
# ``sportsdataverse.football.usage_box`` (the eleven usage / special-teams
# sections, summed per season) and ``sportsdataverse.football.tendencies``
# (team-season and coach-season rows, plus the season-less coach careers).
# One asset per season, ``espn_nfl_<stem>/<stem>_{season}.parquet``; the CFB
# twins are the generated ``load_cfb_*`` loaders in ``cfb/cfb_loaders.py``.
#
# Hand-written on purpose (NFL is not a generated-loader league), so the season
# contract is the nfl_loaders one: a season with no published asset raises
# ``NoDataError`` instead of being skipped. Coverage as published 2026-12-15
# lives in each docstring: 2002-2026 for most sections, from 2014 for the
# participant-based ones (position groups, tackles) and from 2005 for blocks.

_NFL_ESPN_FOOTBALL_FLOOR = 2002

#: usage sections whose seasonal rows come from ESPN play participants
_NFL_ESPN_FOOTBALL_STEMS = (
    "usage_players",
    "usage_position_groups",
    "usage_tackles",
    "usage_position_group_tackles",
    "usage_teams",
    "usage_drive_scripting",
    "usage_st_kickers",
    "usage_st_punters",
    "usage_st_returners",
    "usage_st_blocks",
    "usage_st_team",
    "team_tendencies",
    "coach_tendencies",
)


def _load_nfl_espn_football(
    stem: str, seasons: int | _Iterable[int] | None, return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Read ``espn_nfl_<stem>/<stem>_{season}.parquet`` for every requested season.

    The shared body of the thirteen seasonal ``load_nfl_usage_*`` /
    ``load_nfl_*_tendencies`` loaders. A season below the 2002 floor raises
    ``SeasonNotFoundError``; a season with no published asset raises
    ``NoDataError`` (the hand-written-loader contract). Seasons are unioned with
    ``diagonal_relaxed`` so a column added or widened in a later season does not
    break a multi-season read.
    """
    if stem not in _NFL_ESPN_FOOTBALL_STEMS:
        raise ValueError(f"stem must be one of {list(_NFL_ESPN_FOOTBALL_STEMS)}; got {stem!r}")
    data = _concat_seasons(
        _fetch_nfl_seasons(
            seasons,
            _NFL_ESPN_FOOTBALL_FLOOR,
            lambda s: NFL_ESPN_FOOTBALL_URL.format(stem=stem, season=s),
            progress=False,
        )
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_usage_players(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL player usage leaderboard (``espn_nfl_usage_players`` release).

    One row per (season, possession team, player) for every rusher / receiver:
    rushes, targets, receptions, touches, opportunities, yards, first downs,
    touchdowns, explosive and successful plays, EPA, red-zone and
    scoring-opportunity splits, third downs converted vs expected, and the
    **target / first-down / touch shares** of the team. Built by ``nfl-data``
    from the released play-by-play with
    :func:`sportsdataverse.football.usage_box.create_usage_box` and summed per
    season with :func:`~sportsdataverse.football.usage_box.aggregate_usage_box`.

    Coverage: 2002-2026. ``position_group`` is null before 2014, when the feed
    starts carrying participant positions.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per player per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_players
            usage = load_nfl_usage_players(seasons=[2024])
            print(usage.shape)

        Target-share leaders::

            import polars as pl
            usage.filter(pl.col("targets") >= 50).sort("target_share", descending=True).head(10)

        Pandas round-trip::

            usage_pd = load_nfl_usage_players(seasons=[2024], return_as_pandas=True)

        See Also:
            * :func:`load_cfb_usage_players` -- the college twin
            * :func:`load_nfl_usage_position_groups` -- the same columns per position group

    """
    return _load_nfl_espn_football("usage_players", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_position_groups(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL usage summed per position group (``espn_nfl_usage_position_groups`` release).

    The :func:`load_nfl_usage_players` columns summed per (season, possession
    team, position group). Needs ESPN play participants for the positions, which
    the NFL feed carries from 2014; earlier seasons have no asset.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per position group per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_position_groups
            groups = load_nfl_usage_position_groups(seasons=[2024])
            groups.filter(groups["position_group"] == "WR").sort("target_share", descending=True).head()

    """
    return _load_nfl_espn_football("usage_position_groups", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_tackles(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL tackle leaderboard (``espn_nfl_usage_tackles`` release).

    One row per (season, defending team, tackler): tackles, assists,
    ``tackle_points`` (tackles + 0.5 assists) and the **tackle share** of the
    defense -- its tackle points on its own standing scrimmage snaps, so
    kickoff and punt coverage are counted but not shared -- with the position
    group. Needs the ESPN play participants
    (``tackler_player_ids`` / ``assisted_by_player_ids``), which the NFL feed
    carries from 2014; earlier seasons have no asset.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per tackler per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_tackles
            tackles = load_nfl_usage_tackles(seasons=[2024])
            tackles.sort("tackle_share", descending=True).head(10)

    """
    return _load_nfl_espn_football("usage_tackles", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_position_group_tackles(
    seasons: List[int], return_as_pandas: bool = False
) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL tackles summed per position group (``espn_nfl_usage_position_group_tackles`` release).

    The :func:`load_nfl_usage_tackles` columns summed per (season, defending
    team, position group). Published from 2014 (participant positions).

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per position group per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_position_group_tackles
            groups = load_nfl_usage_position_group_tackles(seasons=[2024])
            groups.filter(groups["position_group"] == "LB").sort("tackle_share", descending=True).head()

    """
    return _load_nfl_espn_football("usage_position_group_tackles", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_teams(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL team usage and situational efficiency (``espn_nfl_usage_teams`` release).

    One row per (season, possession team): plays, rushes, targets, completions,
    first downs, touchdowns, explosive / successful plays, EPA, third downs
    converted over expected, and the **red-zone** and **scoring-opportunity**
    efficiencies (trips, plays, touchdown rate, points per trip, success rate,
    EPA per play). Coverage 2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per team per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_teams
            teams = load_nfl_usage_teams(seasons=[2024])
            teams.sort("rz_points_per_trip", descending=True).select("pos_team", "rz_trips", "rz_points_per_trip")

    """
    return _load_nfl_espn_football("usage_teams", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_drive_scripting(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL scripted vs non-scripted drive efficiency (``espn_nfl_usage_drive_scripting`` release).

    One row per (season, possession team, ``script``), where ``"scripted"`` is
    the team's first two drives of each half and ``"non_scripted"`` the rest:
    drives, plays, EPA per play, success rate, yards per play, points per
    drive, touchdown rate and scoring-opportunity rate. Coverage 2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per (team, script) per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_drive_scripting
            scripts = load_nfl_usage_drive_scripting(seasons=[2024])
            scripts.pivot(on="script", index="pos_team", values="epa_per_play")

    """
    return _load_nfl_espn_football("usage_drive_scripting", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_st_kickers(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL kicker leaderboard (``espn_nfl_usage_st_kickers`` release).

    One row per (season, kicking team, kicker): kickoffs (yards, touchbacks,
    onside, out of bounds) and the coverage allowed on them, field goals by
    range (0-39, 40-49, 50+), long, blocked, EPA, and extra points. Coverage
    2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per kicker per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_st_kickers
            kickers = load_nfl_usage_st_kickers(seasons=[2024])
            kickers.filter(kickers["fg_attempts"] >= 20).sort("fg_pct", descending=True).head()

    """
    return _load_nfl_espn_football("usage_st_kickers", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_st_punters(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL punter leaderboard (``espn_nfl_usage_st_punters`` release).

    One row per (season, punting team, punter): punts, gross and net average
    (net = gross - return yards - 20 per touchback), long, inside the 20,
    touchbacks, fair catches, downed, out of bounds, blocked, returns allowed
    and EPA. Coverage 2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per punter per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_st_punters
            punters = load_nfl_usage_st_punters(seasons=[2024])
            punters.filter(punters["punts"] >= 30).sort("punt_net_avg", descending=True).head()

    """
    return _load_nfl_espn_football("usage_st_punters", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_st_returners(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the ESPN NFL returner leaderboard (``espn_nfl_usage_st_returners`` release).

    One row per (season, returning team, returner): kickoff and punt returns,
    yards, average, long, touchdowns and EPA. Coverage 2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per returner per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_st_returners
            returners = load_nfl_usage_st_returners(seasons=[2024])
            returners.sort("kick_return_yards", descending=True).head()

    """
    return _load_nfl_espn_football("usage_st_returners", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_st_blocks(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL punt and field-goal blocks per player (``espn_nfl_usage_st_blocks`` release).

    One row per (season, blocking team, player): punts blocked, field goals
    blocked and their sum. Published from 2005; earlier seasons have no asset.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per blocker per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_st_blocks
            blocks = load_nfl_usage_st_blocks(seasons=[2024])
            blocks.sort("blocks", descending=True).head()

    """
    return _load_nfl_espn_football("usage_st_blocks", seasons, return_as_pandas)


@cached_loader
def load_nfl_usage_st_team(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL team special-teams totals (``espn_nfl_usage_st_team`` release).

    One row per (season, team): its own kicking, punting and returns, the
    coverage against it (returns, yards and touchdowns allowed on kickoffs and
    punts), field goals, and blocks made (``*_blocks_by``) and suffered.
    Coverage 2002-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per team per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_usage_st_team
            st = load_nfl_usage_st_team(seasons=[2024])
            st.select("pos_team", "punt_net_avg", "kickoff_touchback_rate", "fg_pct").head()

    """
    return _load_nfl_espn_football("usage_st_team", seasons, return_as_pandas)


@cached_loader
def load_nfl_team_tendencies(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL team-season tendencies (``espn_nfl_team_tendencies`` release).

    One row per (season, team) from the released play-by-play, built by
    ``nfl-data`` with :func:`sportsdataverse.football.tendencies.tendencies`.
    Coverage 2002-2026.

    Column families (offense; the ``def_`` twins are the same measures allowed
    while the team's defense was on the field): volume (games, plays, drives),
    pace from ESPN's own drive clock (``sec_per_play``, ``sec_per_play_neutral``,
    ``pace_coverage``), run / pass by situation (``pass_rate_neutral``, by down,
    standard vs passing downs, leading / tied / trailing, by half), efficiency
    (EPA per play, success, yards per play, explosive rate, with rush / pass
    splits; third downs over expected), finishing (red-zone and
    scoring-opportunity trips, touchdown / conversion rates, points per trip;
    scripted vs non-scripted drives) and fourth downs (decisions, go rate, go
    rate when the model says go / kick, agreement rate, win probability left on
    the table). Every rate ships with its numerator and denominator counts (see
    ``sportsdataverse.football.tendencies.RATES``), so rows can be summed and
    re-rated without averaging averages.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per team per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_tendencies
            teams = load_nfl_team_tendencies(seasons=[2024])
            teams.sort("pass_rate_neutral", descending=True).select("pos_team", "pass_rate_neutral", "sec_per_play_neutral")

        Fourth-down aggressiveness against the model::

            teams.select("pos_team", "go_rate_when_model_says_go", "fourth_wp_left_per_decision")

        See Also:
            * :func:`load_nfl_coach_tendencies` -- the same row per head coach
            * :func:`load_cfb_team_tendencies` -- the college twin

    """
    return _load_nfl_espn_football("team_tendencies", seasons, return_as_pandas)


@cached_loader
def load_nfl_coach_tendencies(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL coach-season tendencies (``espn_nfl_coach_tendencies`` release).

    One row per (season, team, head coach): the :func:`load_nfl_team_tendencies`
    columns with the plays attributed per game to the head coach on the
    nflverse schedule (``home_coach`` / ``away_coach``), so a midseason change
    splits the season between both coaches. ``role`` is always ``"HC"``.
    Coverage 2002-2026.

    Column families (offense; the ``def_`` twins are the same measures allowed
    while the coach's defense was on the field): volume (games, plays, drives),
    pace from ESPN's own drive clock (``sec_per_play``, ``sec_per_play_neutral``,
    ``pace_coverage``), run / pass by situation (``pass_rate_neutral``, by down,
    standard vs passing downs, leading / tied / trailing, by half), efficiency
    (EPA per play, success, yards per play, explosive rate, with rush / pass
    splits; third downs over expected), finishing (red-zone and
    scoring-opportunity trips, touchdown / conversion rates, points per trip;
    scripted vs non-scripted drives) and fourth downs (decisions, go rate, go
    rate when the model says go / kick, agreement rate, win probability left on
    the table). Every rate ships with its numerator and denominator counts (see
    ``sportsdataverse.football.tendencies.RATES``), so rows can be summed and
    re-rated without averaging averages.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per (team, coach) per season, with the summed counts and
        the rates recomputed from the sums (a leaderboard never averages
        averages). Multi-season reads are unioned with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 2002.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_coach_tendencies
            coaches = load_nfl_coach_tendencies(seasons=[2024])
            coaches.sort("go_rate_when_model_says_go", descending=True).select("coach", "pos_team", "go_rate_when_model_says_go")

        See Also:
            * :func:`load_nfl_coach_careers` -- every coach season summed into a career row

    """
    return _load_nfl_espn_football("coach_tendencies", seasons, return_as_pandas)


@cached_loader
def load_nfl_coach_careers(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load ESPN NFL head-coach careers (``espn_nfl_coach_careers`` release).

    One season-less file: every published :func:`load_nfl_coach_tendencies`
    season summed per head coach with
    :func:`sportsdataverse.football.tendencies.aggregate_tendencies` -- counts
    summed, rates recomputed from the sums (play-weighted), plus ``teams``,
    ``seasons``, ``first_season`` and ``last_season``. Careers cover exactly the
    seasons published under the coach-tendencies tag, and the file is rebuilt
    whenever any coach-tendencies season is rebuilt.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per head coach.

    Raises:
        NoDataError: If the career asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_coach_careers
            careers = load_nfl_coach_careers()
            careers.filter(careers["games"] >= 100).sort("epa_per_play", descending=True).select("coach", "teams", "games", "epa_per_play")

        See Also:
            * :func:`load_cfb_coach_careers` -- the college twin

    """
    data = _fetch_release_parquet(NFL_ESPN_COACH_CAREERS_URL)
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


# ---------------------------------------------------------------------------
# SDV conference / division reference tables (``nfl_groups`` release)
# ---------------------------------------------------------------------------
# Built by sportsdataverse/sdv-reference-data; the same four tables ship for
# every league under ``{league}_groups`` (the others are generated loaders).
# Hand-written here because NFL is not a generated-loader league, so the season
# contract is the nfl_loaders one: a season with no published asset raises
# ``NoDataError``. Seasons are the STARTING year, 1970 (the AFL-NFL merger) on.

_NFL_GROUPS_FLOOR = 1970


@cached_loader
def load_nfl_groups(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the NFL group lineages (``nfl_groups`` release, ``nfl_groups.parquet``).

    One season-less file with one row per group lineage -- the league
    (``nfl:nfl``), the two conferences and every division -- plus the first and
    last season it had members. ``group_id`` is SDV's own ``nfl:<slug>`` id and
    names a lineage: a rename that keeps continuity keeps the id, a new body gets
    a new one (the AFC Central, dissolved in the 2002 realignment, is not the
    AFC North), and ``notes`` records each call.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per group: ``league``, ``group_id``, ``level``,
        ``first_season``, ``last_season``, ``notes``.

    Raises:
        NoDataError: If the asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_groups
            groups = load_nfl_groups()
            groups.filter(groups["level"] == "division")

        See Also:
            * :func:`load_nfl_group_seasons` -- each group's name and parent per season
            * :func:`load_nfl_team_group_seasons` -- which group every team was in
    """
    data = _fetch_release_parquet(NFL_GROUPS_URL.format(table="groups"))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_group_seasons(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load the NFL groups season by season (``nfl_groups`` release, ``nfl_group_seasons.parquet``).

    One season-less file with one row per group per season it existed: its
    name, short name, abbreviation and parent group AS OF that season (never
    today's label applied to the past) and its member count. ``season`` is the
    STARTING year (2025 = the 2025-26 season).

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per ``(group_id, season)``: ``league``,
        ``group_id``, ``season``, ``level``, ``name``, ``short_name``,
        ``abbreviation``, ``parent_group_id``, ``n_teams``.

    Raises:
        NoDataError: If the asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_group_seasons
            gs = load_nfl_group_seasons()
            gs.filter(gs["season"] == 2001, gs["level"] == "division").select("name", "parent_group_id", "n_teams")

        See Also:
            * :func:`load_nfl_groups` -- one row per group lineage
    """
    data = _fetch_release_parquet(NFL_GROUPS_URL.format(table="group_seasons"))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_group_aliases(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load every label and id sources use for an NFL group (``nfl_groups`` release, ``nfl_group_aliases.parquet``).

    One season-less file: every name, abbreviation, slug and source id that
    ESPN, nflverse or SDV uses for a group, each with the seasons it is valid
    for (``valid_from`` / ``valid_to``, inclusive; null = unbounded). Match a
    source's conference or division label here to reach ``group_id``.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per alias: ``league``, ``group_id``, ``source``,
        ``source_id``, ``name_kind``, ``value``, ``valid_from``, ``valid_to``.

    Raises:
        NoDataError: If the asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_group_aliases
            aliases = load_nfl_group_aliases()
            aliases.filter(aliases["source"] == "espn", aliases["name_kind"] == "abbreviation")

        See Also:
            * :func:`load_nfl_groups` -- one row per group lineage
    """
    data = _fetch_release_parquet(NFL_GROUPS_URL.format(table="group_aliases"))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_team_group_seasons(seasons: List[int], return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load each NFL team's conference and division by season (``nfl_groups`` release).

    One row per team per season: the SDV conference and division group ids
    the team belonged to that season, the team name as of that season, where
    the membership came from, and whether a second source agreed (null when
    only one source covers the season). ``team_id`` is the ESPN team id, as a
    string (``team_id_source`` is ``"espn"``). One asset per season,
    ``nfl_groups/nfl_team_group_seasons_{season}.parquet``, 1970-2026.

    Args:
        seasons (List[int]): Seasons to load, as the season's starting calendar
            year (2024 = the 2024-25 season). Each season is one release asset.
            ``None`` loads the current season, ``True`` every published season, and
            ``[]`` an empty frame (no request).
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per ``(team_id, season)``: ``league``, ``season``,
        ``team_id``, ``team_id_source``, ``team_name``, ``subdivision_id``
        (always null for the NFL), ``conference_id``, ``division_id``,
        ``source``, ``sources_agree``, ``notes``. Multi-season reads are unioned
        with ``diagonal_relaxed``.
        ``seasons=[]`` gives an empty frame with no columns; schema'd empty
        frames come with the dtype contract.

    Raises:
        SeasonNotFoundError: If a requested season is before 1970.
        NoDataError: If a requested season has no published asset.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_group_seasons
            tgs = load_nfl_team_group_seasons(seasons=[2001, 2002])
            tgs.filter(tgs["team_name"].str.contains("Seahawks")).select("season", "conference_id", "division_id")

        See Also:
            * :func:`load_nfl_group_seasons` -- the groups' names as of each season
            * :func:`load_nfl_teams` -- nflverse team metadata
    """
    data = _concat_seasons(
        _fetch_nfl_seasons(
            seasons, _NFL_GROUPS_FLOOR, lambda s: NFL_TEAM_GROUP_SEASONS_URL.format(season=s), progress=False
        )
    )
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_team_aliases(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load every id and name other sources use for an NFL team (``nfl_groups`` release).

    One season-less file: each Fox, Yahoo and CBS team id and name, keyed on
    the ESPN team id (``team_id``, a string; ``team_id_source`` is ``"espn"``),
    with the seasons the source shows it on that team (``valid_from`` /
    ``valid_to``, inclusive, the STARTING year). A source id means something
    only within its source, so filter on ``source`` before joining on
    ``source_id``.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per alias: ``league``, ``team_id``,
        ``team_id_source``, ``source``, ``source_id``, ``id_kind``,
        ``name_kind``, ``value``, ``valid_from``, ``valid_to``,
        ``match_method``, ``evidence``.

    Raises:
        NoDataError: If the asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_team_aliases
            aliases = load_nfl_team_aliases()
            aliases.filter(aliases["source"] == "fox").select("source_id", "team_id", "valid_from", "valid_to")

        See Also:
            * :func:`load_nfl_player_aliases` -- the same map for player ids
            * :func:`load_nfl_team_group_seasons` -- the ESPN team-seasons the windows cover
    """
    data = _fetch_release_parquet(NFL_GROUPS_URL.format(table="team_aliases"))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data


@cached_loader
def load_nfl_player_aliases(return_as_pandas: bool = False) -> pl.DataFrame | _pd.DataFrame:
    """Load every player id other sources use for an ESPN NFL athlete (``nfl_groups`` release).

    One season-less file: each Fox, Yahoo and CBS player id mapped to the ESPN
    athlete id (``athlete_id``, a string; ``athlete_id_source`` is
    ``"espn"``), with the ESPN team the match was made on and the seasons it
    held (``valid_from`` / ``valid_to``, inclusive, the STARTING year).
    ``match_method`` and ``match_confidence`` carry the matching leg's own
    method and score. Filter on ``source`` before joining on
    ``source_player_id``.

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe. If False,
            returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per id, team and season window: ``league``,
        ``athlete_id``, ``athlete_id_source``, ``source``,
        ``source_player_id``, ``team_id``, ``source_team_id``, ``valid_from``,
        ``valid_to``, ``match_method``, ``match_confidence``, ``evidence``.

    Raises:
        NoDataError: If the asset has not been published.

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_player_aliases
            aliases = load_nfl_player_aliases()
            aliases.filter(aliases["source"] == "yahoo").select("source_player_id", "athlete_id").unique()

        See Also:
            * :func:`load_nfl_team_aliases` -- the same map for team ids
            * :func:`load_nfl_ff_playerids` -- the DynastyProcess fantasy id map
    """
    data = _fetch_release_parquet(NFL_GROUPS_URL.format(table="player_aliases"))
    return data.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else data
