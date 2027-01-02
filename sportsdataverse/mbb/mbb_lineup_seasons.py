"""College lineup seasons (BB-D4): ``mbb.lineup_seasons`` / ``wbb.lineup_seasons``.

Builds :func:`sportsdataverse._common.lineup_seasons.lineup_seasons` from the two stats.ncaa.org
releases the college game impact box reads (:mod:`sportsdataverse.mbb.mbb_game_impact`):
possessions, minutes and points are the season sum of ``mbb_game_lineups_used``, and the
four-factor and shot-zone counts come from the ``ncaa_{mbb,wbb}_pbp`` events, each on the lineup
on the floor at the event (a free throw on the lineup at its foul, as its points).

The four-factor counts follow the bigballR ``get_lineups`` rules (:mod:`sportsdataverse.mbb.mbb_ncaa_lineups`),
the rules behind ``ncaa_{mbb,wbb}_team_box``: summed per team and game they equal that team box on every count
(every 2024-25 D1 men's team-game). The shot zones use the rim every in-house metric shares
(:func:`sportsdataverse._common.shot_rim.is_rim`), not bigballR's shot types: a two under 4 ft from the basket
where the ``ncaa_{mbb,wbb}_shots`` chart places it (paired by
:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`, from 2019), else a dunk, layup or
tip-in, or a hook in the paint (``is_paint``, or 2027's ``points_in_paint``); a mid-range attempt is any other
two. The chart puts a third of the 2026 men's layups and dunks 4 ft or more out, so the rim is about 46% of twos
(2026; women's 40%), as in the NBA, not bigballR's 67% (61%).

A season the chart covers only in part mixes the two rules, and the type rule calls far more twos rim: the chart
pairs 34% of the men's twos in 2019, 78% in 2020, 88% in 2021 and 91-99.7% after, so the men's rim share steps
from 50-56% (to 2018, types only) to 53% (2019) and 42-46% (2020-2027). Within a season the uncharted games skew
their teams: in 2020 a men's team whose games the chart mostly missed averages a 49.5% rim share against 39.7%
for one it covers for at least 95% of its twos. Read ``rim_rate`` and its ranks in 2019-2021 with that in mind. The
mixed rule stays (owner, 2026-12-07); the per-game outputs flag each game instead: ``rim_source`` is ``"chart"`` when
the chart places any of the game's field goals (its unplaced twos still take the stand-in), else ``"stand-in"``
(every game before 2019), on
:func:`~sportsdataverse.mbb.mbb_game_stints.mbb_game_units` and the college EPV tables
(:mod:`sportsdataverse.mbb.mbb_epv`). Chart coverage of the games with a possession, and of the twos (the releases
of 2026-12-07; seasons named by the year they end):

======  ==============  ==============  ==============  ==============
season  men's games     men's twos      women's games   women's twos
======  ==============  ==============  ==============  ==============
2019    36.0% of 6,040  33.7%           35.1% of 5,647  32.8%
2020    83.8% of 5,782  78.3%           83.1% of 5,430  78.2%
2021    93.7% of 4,269  87.7%           93.6% of 3,815  87.5%
2022    97.2% of 5,970  91.2%           97.0% of 5,508  91.0%
======  ==============  ==============  ==============  ==============

The ESPN-side
:func:`~sportsdataverse.mbb.mbb_shots_adapter.espn_shots_to_canonical` (``mbb_shot_quality``, with its published
zone baselines) keeps its own rim (a rim type or within 4 ft) for now. They are counted from the
play-by-play rather than read from the ``ncaa_{mbb,wbb}_lineups`` stints: those name players (no NCAA player id to
join on), have no 2026 rows, and come from the cbb-explorer port.

``team_id`` is the ESPN team id (Int64) and the player ids are stats.ncaa.org ids (String), as in
the game impact box. A non-D1 opponent has no ESPN team id, so its units get no row.
"""

from __future__ import annotations

import pandas as pd
import polars as pl

from sportsdataverse._common.rate_gates import NCAA_LEVEL
from sportsdataverse._common.shot_rim import is_rim
from sportsdataverse._common.game_impact import credit_free_throws_to_foul_lineup
from sportsdataverse._common.lineup_seasons import COUNTS, ZONE_COUNTS, lineup_count_schema, lineup_seasons
from sportsdataverse.mbb.mbb_game_impact import (
    _check_league,
    _load_releases,
    _period_bounds,
    _slots,
    _teams,
    ncaa_impact_rows,
)
from sportsdataverse._codegen_runtime import _as_season_list
from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _SHOT_PBP, ncaa_pbp_shot_locations

__all__ = ["mbb_lineup_seasons", "ncaa_lineup_count_rows"]

_PLAYER = pl.Utf8()
_COUNT_ROWS = lineup_count_schema(_PLAYER, zones=True)
#: The default rank gate, offensive plus defensive possessions (about 100 each way): a D1 team
#: plays some 2,100 possessions a side, and 200 keeps each season's main units in the cohort.
MIN_POSS = 200


#: The first season of the ``ncaa_{mbb,wbb}_shots`` chart.
_FIRST_CHART = 2019


def _event_counts(columns: list[str]) -> dict[str, pl.Expr]:
    """Each count as a 0/1 expression on one pbp event (bigballR's rules; the shared rim for the zones)."""
    made = pl.col("event_result") == "made"
    shot = pl.col("shot_value")
    distance = pl.col("shot_distance") if "shot_distance" in columns else pl.lit(None, dtype=pl.Float64)
    # the paint tag; the 2027 release carries the producer's ``points_in_paint`` qualifier instead
    paint = (
        pl.col("is_paint")
        if "is_paint" in columns
        else (pl.col("points_in_paint") == 1)
        if "points_in_paint" in columns
        else None
    )
    rim = (shot == 2) & is_rim(distance, pl.col("event_type"), paint)
    flags = {
        "fga": shot.is_in([2, 3]),
        "fgm": shot.is_in([2, 3]) & made,
        "fg3a": shot == 3,
        "fg3m": (shot == 3) & made,
        "fta": shot == 1,
        "oreb": pl.col("event_type") == "Offensive Rebound",
        "dreb": pl.col("event_type") == "Defensive Rebound",
        "tov": pl.col("event_type") == "Turnover",
        "rima": rim,
        "rimm": rim & made,
        "mida": (shot == 2) & ~rim,
        "midm": (shot == 2) & ~rim & made,
    }
    return {c: flags[c].fill_null(False).cast(pl.Int64) for c in (*COUNTS, *ZONE_COUNTS)}


def _load_shots(seasons: int | list[int], league: str) -> pl.DataFrame | None:
    """The ``ncaa_{mbb,wbb}_shots`` chart of ``seasons`` from 2019 on (``None`` before)."""
    charted = [s for s in _as_season_list(seasons) if s >= _FIRST_CHART]
    if not charted:
        return None
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_ncaa_wbb_shots as load
    else:
        from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_shots as load
    return load(charted)


def _chart_feet(pbp: pl.DataFrame, shots: pl.DataFrame | None) -> pl.Series | None:
    """The chart's distance for each ``pbp`` row it pairs (null where it pairs none); ``None`` without a chart."""
    if shots is None or shots.height == 0 or pbp.height == 0:  # nothing to pair: an empty release stays empty
        return None
    # pair on the columns the pairing reads: a copy of the whole pbp would be most of the peak memory again
    return ncaa_pbp_shot_locations(pbp.select(*(c for c in _SHOT_PBP if c in pbp.columns)), shots)["shot_distance"]


def _rim_sources(pbp: pl.DataFrame, feet: pl.Series | None) -> pl.DataFrame:
    """Each contest's ``rim_source`` by ``game_id`` (String): ``"chart"`` when ``feet`` places any of its shots.

    ``feet`` is :func:`_chart_feet` of the same ``pbp`` (``None``: every game is ``"stand-in"``).
    """
    if pbp.height == 0 or "contest_id" not in pbp.columns:  # an empty release: the documented empty schema
        return pl.DataFrame(schema={"game_id": pl.Utf8, "rim_source": pl.Utf8})
    chart = pl.lit(feet) if feet is not None else pl.lit(None, dtype=pl.Float64)
    return (
        pbp.select(pl.col("contest_id").cast(pl.Utf8).alias("game_id"), chart.alias("_chart"))
        .group_by("game_id")
        .agg(
            pl.when(pl.col("_chart").is_not_null().any())
            .then(pl.lit("chart"))
            .otherwise(pl.lit("stand-in"))
            .alias("rim_source")
        )
    )


def ncaa_lineup_count_rows(
    pbp: pl.DataFrame, *, league: str = "mens", shots: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Map the stats.ncaa.org pbp onto the lineup-seasons count frame.

    Each shot, free throw, rebound and turnover counts for the side whose ``event_team`` it is,
    on the lineup at the event; a free throw on the lineup at the most recent foul
    (:func:`sportsdataverse._common.game_impact.credit_free_throws_to_foul_lineup`), unless that
    foul is from an earlier period and clock has run in the free throw's. Events with no count are
    dropped.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows, in release (game) order.
        league: ``"mens"`` or ``"womens"``: halves, or the women's quarters from 2016, set where
            each period's clock starts.
        shots: ``load_ncaa_mbb_shots`` / ``load_ncaa_wbb_shots`` rows of the same contests (from 2019): a two the
            chart places under 4 ft is a rim attempt whatever its type. Without them (or for a shot they do not
            pair) the rim is a dunk, layup or tip-in, or a hook in the paint. Without ``shots`` (or with none), a
            ``shot_distance`` column already on ``pbp``
            (:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`) is read as is; with
            them, the pairing replaces it.

    Returns:
        One row per counted event in
        :func:`sportsdataverse._common.lineup_seasons.lineup_count_schema` (with the shot zones)
        and String player ids.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``shots`` lacks a column the chart pairing
            reads (:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
            from sportsdataverse.mbb.mbb_lineup_seasons import ncaa_lineup_count_rows
            rows = ncaa_lineup_count_rows(load_ncaa_mbb_pbp(2025))
    """
    _check_league(league)
    if pbp.height == 0:
        return pl.DataFrame(schema=_COUNT_ROWS)
    feet = _chart_feet(pbp, shots)
    if feet is not None:
        pbp = pbp.with_columns(feet)
    counts = _event_counts(pbp.columns)
    start, _ = _period_bounds(league)
    side = {s: pl.col("event_team") == pl.col(s) for s in ("home", "away")}
    # No sort: the release is in game order, and the foul fill runs ``over`` the game, which keeps
    # each game's rows in that order.
    events = pbp.select(
        *_teams(),
        *_slots(),
        *[pl.when(side[s]).then(e).otherwise(0).alias(f"{s}_{c}") for s in side for c, e in counts.items()],
        "event_type",
        "foul_class",
        "period",
        pl.col("game_seconds").alias("_clock"),
        # once clock has run in a period it has run: a later clock correction does not undo it
        (pl.col("game_seconds").cast(pl.Float64) > start)
        .cum_max()
        .over("season", "contest_id", "period")
        .alias("_clock_ran"),
        # The foul-lineup helper moves points and splits clocked rows; with neither, it only moves
        # the slots of each free throw.
        pl.lit(0.0).alias("seconds"),
        pl.lit(0).alias("home_pts"),
        pl.lit(0).alias("away_pts"),
    )
    events = credit_free_throws_to_foul_lineup(
        events.with_columns(pl.struct("season", "game_id").alias("_game")),
        game="_game",
        is_free_throw=pl.col("event_type") == "Free Throw",
        is_foul=pl.col("foul_class").is_not_null(),
        period="period",
        clock_ran=pl.col("_clock_ran"),
        clock="_clock",
    )
    counted = pl.any_horizontal([pl.col(f"{s}_{c}") > 0 for s in side for c in counts])
    return events.filter(counted).select(list(_COUNT_ROWS)).cast(_COUNT_ROWS)


def mbb_lineup_seasons(
    seasons: int | list[int],
    *,
    league: str = "mens",
    min_poss: int = MIN_POSS,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """College lineup seasons: 2-, 3-, 4- and 5-man units with ratings, four factors and shot zones.

    The definitions are in :mod:`sportsdataverse._common.lineup_seasons`.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2025`` is 2024-25).
        league: ``"mens"`` or ``"womens"`` (:func:`sportsdataverse.wbb.wbb_lineup_seasons.wbb_lineup_seasons`).
        min_poss: The rank gate, offensive plus defensive possessions (default 200).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, n_players, lineup_id)``: ``n_players`` (2 to 5),
        ``lineup_id`` (the NCAA player ids sorted and joined with ``-``), ``player_1..5``,
        ``minutes``, ``poss`` / ``opp_poss``, ``pts`` / ``opp_pts``, ``plus_minus``, ``off_rtg`` /
        ``def_rtg`` / ``net_rtg`` (per 100 possessions), the four factors for and against
        (``efg_pct``, ``tov_pct``, ``orb_pct``, ``ft_rate``, ``opp_*``), the shot zones for and
        against (``rim_rate``, ``mid_rate``, ``fg3_rate`` shares of field-goal attempts and
        ``rim_pct``, ``mid_pct``, ``fg3_pct`` make rates, ``opp_*``), and for every rate
        ``<m>_rank`` / ``<m>_pct`` (within the season and unit size, among units with at least
        ``min_poss``) and ``<m>_n``. ``team_id`` is the ESPN team id (Int64). Empty input
        returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_lineup_seasons import mbb_lineup_seasons
            units = mbb_lineup_seasons(2025)
            units.filter(n_players=2).sort("net_rtg_rank").head()
    """
    _check_league(league)
    # Each release must see the same seasons exactly once, including for generator inputs.
    seasons = list(dict.fromkeys(_as_season_list(seasons)))
    pbp, possessions = _load_releases(seasons, league)
    counts = ncaa_lineup_count_rows(pbp, league=league, shots=_load_shots(seasons, league))
    rows = ncaa_impact_rows(pbp, possessions, league=league)
    del pbp, possessions  # the pbp read is most of the peak memory; free it before the roll-up
    out = lineup_seasons(rows, counts, player_dtype=_PLAYER, min_poss=min_poss, zones=True, level=NCAA_LEVEL[league])
    return out.to_pandas() if return_as_pandas else out
