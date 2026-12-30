"""NBA / WNBA share of defensive possessions a player ends: ``nba_player_possessions_ended``.

A defender ends a possession in three ways: a steal, a block the defense recovers, or a charge
drawn. The share is those three over the possessions the player defended. It is a count of what was
done, not an estimate of what it was worth; :func:`~sportsdataverse.nba.nba_player_factor_rapm.nba_player_factor_rapm`'s
``d_tov_rapm`` is the estimate, from every turnover the team forced with the player on the floor.

Sources, all release files: ``nba_stats_pbp`` (steals, blocks, and the rebound after a block),
``nba_stats_possessions`` (who defended each possession), ``nba_stats_schedules`` (the season type)
and ``nba_stats_hustle`` (charges drawn). A block counts only when the next play is a rebound the
offense did not get; the defense recovers 57% to 59% of blocks in every NBA
season from 2021-22 and 52% to 54% in the WNBA from 2024 to 2026.

Limits. The play-by-play never names who drew an offensive foul, so charges come from the hustle
season totals: the NBA from 2015-16, regular season and playoffs only. Everywhere else (the WNBA,
earlier seasons, the play-in and preseason) ``charges_drawn`` is null, ``charges_counted`` is false
and the share is steals plus recovered blocks; don't compare the two kinds. Offensive fouls that are
not charges, about three in four of them, are credited to nobody.

The play-by-play's steals and blocks equal the official box score's for every player in all 1,230
NBA regular-season games of 2025-26 but one block, and in all 330 WNBA games of 2026.

How it behaves (NBA regular seasons 2021-22 to 2025-26, players over 1,000 defensive possessions):
the mean share is 2.3%, the 90th percentile 3.3% and the maximum 6.1%. It repeats from one season to
the next at r 0.76 (95% interval 0.72 to 0.79, 1,167 pairs), against 0.44 for ``d_tov_rapm``. The two
are related but not the same thing: r 0.44 (0.38 to 0.49) within a season. Steals carry that link
(r 0.57); recovered blocks have none (r -0.05), because a block is not a turnover.

WNBA regular seasons 2024 to 2026, players over 500: mean 2.4%, season to season r 0.67 (0.56 to
0.74, 195 pairs) against 0.26 for ``d_tov_rapm``, and r 0.32 (0.22 to 0.42) with it within a season.
"""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse._common.league_context import MIN_COHORT_PLAYERS, attach_ranks
from sportsdataverse.nba.nba_game_impact import _check_league
from sportsdataverse.nba.nba_lineup_seasons import _SEASON_TYPES

__all__ = ["nba_player_possessions_ended"]

#: The rank gate, defensive possessions: the floor the module's repeatability figures use.
_MIN_DEF_POSS = {"00": 1000, "10": 500}
#: The first season (by end year) and the season types of the ``nba_stats_hustle`` release.
_HUSTLE_FIRST, _HUSTLE_TYPES = 2016, ("regular-season", "playoffs")
_KEYS = ["season", "player_id"]
_DEFENDERS = [f"def_player_{i}" for i in range(1, 6)]
_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "player_id": pl.Int64(),
    "def_poss": pl.Int64(),
    "steals": pl.Int64(),
    "blocks": pl.Int64(),
    "blocks_recovered": pl.Int64(),
    "charges_drawn": pl.Int64(),
    "charges_counted": pl.Boolean(),
    "poss_ended": pl.Int64(),
    "poss_ended_share": pl.Float64(),
    "poss_ended_share_rank": pl.Float64(),
    "poss_ended_share_pct": pl.Float64(),
}


def _possessions_ended(
    pbp: pl.DataFrame, possessions: pl.DataFrame, schedule: pl.DataFrame, charges: pl.DataFrame, *, min_poss: int
) -> pl.DataFrame:
    """The table for the games of ``schedule``; ``charges`` is ``season``, ``player_id``, ``charges_drawn``.

    A season with no row in ``charges`` was not tracked: its players get a null, not a zero.
    """
    if pbp.height == 0 or possessions.height == 0 or schedule.height == 0:
        return pl.DataFrame(schema=_SCHEMA)
    games = schedule.select(pl.col("game_id").cast(pl.Utf8)).unique()
    poss = possessions.with_columns(pl.col("game_id").cast(pl.Utf8)).join(games, on="game_id", how="semi")
    # A replayed page can repeat both a block and its following rebound.
    # Deduplicate before shifting so a duplicate cannot change recovery or score twice.
    plays = (
        pbp.with_columns(pl.col("game_id").cast(pl.Utf8))
        .join(games, on="game_id", how="semi")
        .unique(
            subset=[
                "game_id",
                "order_index",
                "person_id",
                "is_steal",
                "is_block",
                "is_rebound",
                "is_offensive_rebound",
            ],
            maintain_order=True,
        )
    )
    defended = (
        poss.filter(pl.col("count_as_possession"))
        .select(pl.col("season", *_DEFENDERS).cast(pl.Int64))
        .unpivot(_DEFENDERS, index="season", value_name="player_id")
        .drop_nulls("player_id")
        .group_by(_KEYS)
        .agg(def_poss=pl.len().cast(pl.Int64))
    )
    seasons = poss.select("game_id", pl.col("season").cast(pl.Int64)).unique()
    recovered = (pl.col("is_rebound") & ~pl.col("is_offensive_rebound")).shift(-1).over("game_id").fill_null(False)
    stops = (
        plays.sort("game_id", "order_index")
        .with_columns(_recovered=recovered)
        .filter(pl.col("is_steal") | pl.col("is_block"))
        .join(seasons, on="game_id", how="inner")
        .group_by("season", player_id=pl.col("person_id").cast(pl.Int64))
        .agg(
            steals=pl.col("is_steal").sum().cast(pl.Int64),
            blocks=pl.col("is_block").sum().cast(pl.Int64),
            blocks_recovered=(pl.col("is_block") & pl.col("_recovered")).sum().cast(pl.Int64),
        )
    )
    tracked = charges.select(pl.col("season").cast(pl.Int64).unique()).to_series()
    drawn = charges.group_by(pl.col(_KEYS).cast(pl.Int64)).agg(pl.col("charges_drawn").sum().cast(pl.Int64))
    counts = ["steals", "blocks", "blocks_recovered"]
    out = (
        defended.join(stops, on=_KEYS, how="left")
        .join(drawn, on=_KEYS, how="left")
        .with_columns(pl.col(counts).fill_null(0), charges_counted=pl.col("season").is_in(tracked.implode()))
        .with_columns(charges_drawn=pl.when("charges_counted").then(pl.col("charges_drawn").fill_null(0)))
        .with_columns(poss_ended=pl.sum_horizontal("steals", "blocks_recovered", "charges_drawn"))
        .with_columns(poss_ended_share=pl.col("poss_ended") / pl.col("def_poss"))
    )
    ranked = attach_ranks(
        out, ["poss_ended_share"], min_cohort=MIN_COHORT_PLAYERS, qualifier=pl.col("def_poss") >= min_poss
    )
    return ranked.select(pl.col(c).cast(t) for c, t in _SCHEMA.items()).sort(
        "season",
        "poss_ended_share_rank",
        "poss_ended_share",
        "player_id",
        descending=[False, False, True, False],
        nulls_last=True,
    )


def _load(seasons: list[int], league_id: str, season_type: str) -> tuple[pl.DataFrame, ...]:
    """The (plays, possessions, schedule, charges) releases for ``seasons`` (named by the year they end)."""
    no_charges = pl.DataFrame(schema={"season": pl.Int64, "player_id": pl.Int64, "charges_drawn": pl.Int64})
    if league_id == "10":
        from sportsdataverse.wnba import wnba_loaders as W

        return (
            W.load_wnba_stats_pbp(seasons),
            W.load_wnba_stats_possessions(seasons),
            W.load_wnba_stats_schedules(seasons),
            no_charges,
        )
    from sportsdataverse.nba import nba_loaders as N
    from sportsdataverse.nba.nba_loaders_extra import load_nba_stats_hustle_player

    starts = [s - 1 for s in seasons]  # the NBA loaders take the start year
    hustle = [s - 1 for s in seasons if s >= _HUSTLE_FIRST] if season_type in _HUSTLE_TYPES else []
    charges = load_nba_stats_hustle_player(hustle, season_type, "totals") if hustle else no_charges
    if charges.height == 0:
        charges = no_charges
    return (
        N.load_nba_stats_pbp(starts),
        N.load_nba_stats_possessions(starts),
        N.load_nba_stats_schedules(starts),
        charges,
    )


def nba_player_possessions_ended(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = "regular-season",
    min_poss: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The share of defensive possessions each player ended, per player-season.

    A steal, a block the defense recovered, or a charge drawn, over the possessions the player defended. The
    module's text has the limits: charges are counted in the NBA from 2015-16 only.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        season_type: ``"regular-season"`` (default), ``"preseason"``, ``"playoffs"`` or
            ``"play-in"``, matched to the schedule's ``season_type``.
        min_poss: The rank gate, defensive possessions. Defaults to 1,000 (NBA) or 500 (WNBA).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, player_id)``, ranked players first: ``def_poss``, the ``steals``,
        ``blocks``, ``blocks_recovered`` and ``charges_drawn`` counts, ``charges_counted`` (false
        where charges are not published, and ``charges_drawn`` is null), ``poss_ended``,
        ``poss_ended_share`` (0 to 1), and its ``_rank`` / ``_pct`` within the season among players
        with at least ``min_poss`` defensive possessions. Ids are the stats.nba.com ids (Int64).
        Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"`` or ``season_type`` is not one
            of the four above.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_player_possessions_ended import nba_player_possessions_ended
            ended = nba_player_possessions_ended(2026)
            ended.select("player_id", "def_poss", "poss_ended", "poss_ended_share").head()

        Beside the turnover part of defensive RAPM::

            from sportsdataverse.nba import nba_player_factor_rapm
            rapm = nba_player_factor_rapm(2026).select("season", "player_id", "d_tov_rapm")
            ended.join(rapm, on=["season", "player_id"], how="left")
    """
    _check_league(league_id)
    if season_type not in _SEASON_TYPES:
        raise ValueError(f"season_type must be one of {list(_SEASON_TYPES)}, got {season_type!r}")
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    pbp, possessions, schedule, charges = _load(seasons_list, league_id, season_type)
    if schedule.height:
        schedule = schedule.filter(pl.col("season_type") == season_type)
    gate = _MIN_DEF_POSS[league_id] if min_poss is None else min_poss
    out = _possessions_ended(pbp, possessions, schedule, charges, min_poss=gate)
    return out.to_pandas() if return_as_pandas else out
