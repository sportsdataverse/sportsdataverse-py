"""NBA / WNBA lineup seasons (BB-D4): ``nba.lineup_seasons``.

Builds :func:`sportsdataverse._common.lineup_seasons.lineup_seasons` from the four stats.nba.com
releases the game impact box reads (:mod:`sportsdataverse.nba.nba_game_impact`): possessions,
minutes and points are the season sum of ``nba_game_lineups_used``, and the four-factor counts come
from the ``nba_stats_possessions`` rows (each possession's shots, free throws, rebounds and
turnovers on the lineup that started it). The shot zones come from the pbp shots of each possession,
a rim attempt being a two from under 4 feet. ``league_id="10"`` reads the WNBA twins;
:mod:`sportsdataverse.wnba.wnba_lineup_seasons` binds it.

Checked against stats.nba.com's five-man ``lineups`` dashboard (Base and Advanced, Regular Season,
2024-25), on the 113 units over 200 of its possessions: the points scored are equal on 57% of them
(median difference 0), the minutes agree at the median, the net rating differs by a median of 1.5
(64.6% within 2.0, max 10.8) and the eFG% by under 0.05. stats.nba.com counts a possession for
every lineup on the floor during it, so its possession counts run about 4% above these (each
possession here belongs to the lineup that started it, which keeps the lineups adding up to the
team), and ``off_rtg`` / ``def_rtg`` each run about 5 above its ratings; in ``net_rtg`` the two
offsets largely cancel (the median gap of 1.5 above). ``lineup_id`` sorts the stats.nba.com ids numerically.
"""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse._common.rate_gates import NBA_LEVEL
from sportsdataverse._common.game_impact import AWAY_SLOTS, HOME_SLOTS
from sportsdataverse._common.lineup_seasons import COUNTS, ZONE_COUNTS, lineup_count_schema, lineup_seasons
from sportsdataverse._common.shot_rim import is_rim, legacy_distance_ft
from sportsdataverse.nba.nba_game_impact import _check_league, _load_releases, _possession_rows, nba_impact_rows

__all__ = ["nba_lineup_count_rows", "nba_lineup_seasons"]

_PLAYER = pl.Int64()
#: The schedule ``season_type`` values a season table is built for.
_SEASON_TYPES = ("regular-season", "preseason", "playoffs", "play-in")
#: league_id -> the default rank gate (offensive plus defensive possessions): 400 is about 200
#: each way, the roadmap's population for the stats.nba.com check; the WNBA's 44-game season
#: halves it.
_MIN_POSS = {"00": 400, "10": 200}


def _zone_counts(possessions: pl.DataFrame, pbp: pl.DataFrame) -> pl.DataFrame:
    """Add each possession's rim and mid-range attempts and makes (``ZONE_COUNTS``) from the pbp shots.

    A shot belongs to the possession whose ``start_order_index`` is the last at or before its
    ``order_index``; only the offense's twos count. A rim attempt is a two at the rim
    (:func:`sportsdataverse._common.shot_rim.is_rim`: under 4 ft from ``x_legacy`` / ``y_legacy``, else from the
    whole-foot ``shot_distance``; with neither, a dunk, layup or tip-in ``sub_type``).
    """
    distance = pl.col("shot_distance").cast(pl.Float64)
    if {"x_legacy", "y_legacy"} <= set(pbp.columns):
        distance = pl.coalesce(legacy_distance_ft(), distance)
    shot_type = pl.col("sub_type") if "sub_type" in pbp.columns else None
    shots = (
        pbp.filter((pl.col("is_field_goal") == True) & (pl.col("shot_value") == 2))  # noqa: E712
        .select(
            pl.col("game_id").cast(pl.Utf8),
            pl.col("order_index").cast(pl.Int64),
            pl.col("team_id").cast(pl.Int64).alias("_shooter"),
            is_rim(distance, shot_type).alias("_rim"),
            (pl.col("is_made_shot") == True).fill_null(False).alias("_made"),  # noqa: E712
        )
        .sort("game_id", "order_index")
    )
    starts = (
        possessions.select(
            pl.col("game_id").cast(pl.Utf8),
            pl.col("start_order_index").cast(pl.Int64),
            pl.col("offense_team_id").cast(pl.Int64).alias("_offense"),
        )
        .unique(["game_id", "start_order_index"])
        .sort("game_id", "start_order_index")
    )
    own = (
        shots.join_asof(
            starts, left_on="order_index", right_on="start_order_index", by="game_id", check_sortedness=False
        )
        .filter(pl.col("_shooter") == pl.col("_offense"))
        .group_by("game_id", "start_order_index")
        .agg(
            pl.col("_rim").sum().alias("rima"),
            (pl.col("_rim") & pl.col("_made")).sum().alias("rimm"),
            (~pl.col("_rim")).sum().alias("mida"),
            (~pl.col("_rim") & pl.col("_made")).sum().alias("midm"),
        )
    )
    keyed = possessions.with_columns(pl.col("game_id").cast(pl.Utf8), pl.col("start_order_index").cast(pl.Int64))
    return keyed.join(own, on=["game_id", "start_order_index"], how="left").with_columns(
        pl.col(ZONE_COUNTS).fill_null(0).cast(pl.Int64)
    )


def nba_lineup_count_rows(
    possessions: pl.DataFrame, schedule: pl.DataFrame, *, pbp: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Map ``nba_stats_possessions`` rows onto the lineup-seasons count frame.

    Each possession's counts go to the side that had the ball, its ``dreb`` (the defense's
    defensive rebounds) to the other side, on the possession's lineup. A possession whose offense
    is neither team of its ``schedule`` game is dropped, as in the game impact box.

    Args:
        possessions: ``load_nba_stats_possessions`` / ``load_wnba_stats_possessions`` rows
            (``fg2a``, ``fg2m``, ``fg3a``, ``fg3m``, ``fta``, ``oreb``, ``dreb``, ``tov``; with
            ``pbp``, also ``start_order_index``).
        schedule: The games to keep (``game_id``, ``home_team_id``, ``away_team_id``).
        pbp: ``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows (``game_id``, ``order_index``,
            ``team_id``, ``is_field_goal``, ``is_made_shot``, ``shot_value``, ``shot_distance``).
            When given, the rows also carry the shot-zone counts (``rima``, ``rimm``, ``mida``,
            ``midm``): each two the offense took in the possession, at the rim when it was under
            4 feet, mid-range otherwise.

    Returns:
        One row per possession in :func:`sportsdataverse._common.lineup_seasons.lineup_count_schema`
        (with the shot zones when ``pbp`` is given) with Int64 player ids.

    Raises:
        ValueError: If a count column holds a null in a possession of a ``schedule`` game.

    Example:
        Quick start::

            from sportsdataverse.nba import nba_loaders as L
            from sportsdataverse.nba.nba_lineup_seasons import nba_lineup_count_rows
            rows = nba_lineup_count_rows(L.load_nba_stats_possessions(2024), L.load_nba_stats_schedules(2024))
    """
    names = COUNTS + (ZONE_COUNTS if pbp is not None else ())
    schema = lineup_count_schema(_PLAYER, zones=pbp is not None)
    if possessions.height == 0 or schedule.height == 0:
        return pl.DataFrame(schema=schema)
    games = schedule.select(
        pl.col("game_id").cast(pl.Utf8), pl.col("home_team_id").cast(pl.Int64), pl.col("away_team_id").cast(pl.Int64)
    ).unique("game_id")
    sources = ("fg2a", "fg2m", "fg3a", "fg3m", "fta", "oreb", "dreb", "tov")
    # Only the schedule's games: a null in a possession the build never reads must not stop it.
    possessions = possessions.filter(pl.col("game_id").cast(pl.Utf8).is_in(games["game_id"].implode()))
    nulls = [c for c in sources if possessions[c].null_count()]
    if nulls:  # a missing count would zero a known one (fga = fg2a + fg3a) and skew every rate over it
        raise ValueError(f"possessions carry null counts in {nulls}; the four factors need every count")
    poss = possessions.with_columns(
        (pl.col("fg2a") + pl.col("fg3a")).alias("fga"), (pl.col("fg2m") + pl.col("fg3m")).alias("fgm")
    )
    if pbp is not None:
        poss = _zone_counts(poss, pbp)
    rows = _possession_rows(poss, games, keep=names)
    on_ball = {"home": pl.col("home_poss") == 1, "away": pl.col("away_poss") == 1}
    # Every count is the offense's except dreb, which the defense grabbed.
    owner = {side: {c: on_ball[other] if c == "dreb" else on_ball[side] for c in names} for side, other in
             (("home", "away"), ("away", "home"))}  # fmt: skip
    keys = ("season", "game_id", "home_team_id", "away_team_id", *HOME_SLOTS, *AWAY_SLOTS)
    return rows.select(
        *keys,
        *[
            pl.when(owner[side][c]).then(pl.col(c)).otherwise(0).fill_null(0).alias(f"{side}_{c}")
            for side in ("home", "away")
            for c in names
        ],
    ).cast(schema)


def nba_lineup_seasons(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
    min_poss: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Lineup seasons: 2-, 3- and 5-man units with possessions, minutes, ratings, four factors and shot zones.

    The definitions are in :mod:`sportsdataverse._common.lineup_seasons`.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        season_type: ``"regular-season"`` (default), ``"preseason"``, ``"playoffs"`` or
            ``"play-in"``, matched to the schedule's ``season_type``.
        min_poss: The rank gate, offensive plus defensive possessions. Defaults to 400 (NBA) or
            200 (WNBA).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, n_players, lineup_id)``: ``n_players`` (2, 3 or 5),
        ``lineup_id`` (the player ids sorted and joined with ``-``), ``player_1..5``, ``minutes``,
        ``poss`` / ``opp_poss``, ``pts`` / ``opp_pts``, ``plus_minus``, ``off_rtg`` / ``def_rtg`` /
        ``net_rtg`` (per 100 possessions), the four factors for (``efg_pct``, ``tov_pct``,
        ``orb_pct``, ``ft_rate``) and against (``opp_*``) as fractions, the shot zones for and against
        (``rim_rate`` / ``mid_rate`` / ``fg3_rate`` and ``rim_pct`` / ``mid_pct`` / ``fg3_pct``, the
        rim a two from under 4 feet), and for every rate
        ``<m>_rank`` / ``<m>_pct`` (within the season and unit size, among units with at least
        ``min_poss``) and ``<m>_n``. Ids are the stats.nba.com ids (Int64). Empty input returns
        that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``, ``season_type`` is not one
            of the four above, or the possessions carry a null shot, free-throw, rebound or
            turnover count.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_lineup_seasons import nba_lineup_seasons
            units = nba_lineup_seasons(2025)
            units.filter(n_players=5).sort("net_rtg_rank").head()
    """
    _check_league(league_id)
    if season_type not in _SEASON_TYPES:
        raise ValueError(f"season_type must be one of {list(_SEASON_TYPES)}, got {season_type!r}")
    pbp, game_lineups, possessions, schedule = _load_releases(seasons, league_id)
    if schedule.height:
        schedule = schedule.filter(pl.col("season_type") == season_type)
    out = lineup_seasons(
        nba_impact_rows(pbp, game_lineups, possessions, schedule, league_id=league_id),
        nba_lineup_count_rows(possessions, schedule, pbp=pbp),
        player_dtype=_PLAYER,
        min_poss=_MIN_POSS[league_id] if min_poss is None else min_poss,
        zones=True,
        level=NBA_LEVEL[league_id],
    )
    return out.to_pandas() if return_as_pandas else out
