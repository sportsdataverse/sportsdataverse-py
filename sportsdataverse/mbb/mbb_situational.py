"""College situational splits (BB-D21): ``mbb.situational_{team,player,lineup}`` (and wbb).

Builds the :mod:`sportsdataverse._common.situational_splits` tables from three releases (a fourth
for the per-game team table):

* ``ncaa_{mbb,wbb}_possessions`` -- the possessions, through BB-D3's
  :func:`~sportsdataverse.mbb.mbb_team_season_rates.ncaa_possession_rate_rows` (points, clock and
  the clutch window), with the release's own ``is_transition`` and ``is_garbage_time`` (bigballR's
  rules, the transition one corrected by ``fix_transition``; the garbage-time rule is the one BB-D7
  ported to the pros) and the ten players on the floor
  (``{home,away}_{1..5}_player_id``);
* the ESPN schedule -- ``neutral_site``, by ``espn_game_id``;
* ``mbb_ratings`` / ``wbb_ratings`` -- the published adjusted ratings (BB-D19's college source), for
  the ``opponent`` family's top 25, among teams with at least half the most games (non-D1 out).
  The ranking is the release at call time (mid-season, the ratings to date) and is hindsight: the
  split games are in it, so it describes the schedule and is not a predictive feature;
* ``ncaa_{mbb,wbb}_pbp`` -- the events, for the box counts :func:`mbb_situational_team_games`
  carries on its ``all`` and ``garbage`` rows (:func:`ncaa_team_game_counts`), and for each
  possession's shots, turnovers and offensive rebounds in both team tables
  (:func:`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_possessions_canonical`).

``game_id`` is the stats.ncaa.org ``contest_id``, ``team_id`` the ESPN team id (Int64) and
``player_id`` the stats.ncaa.org player id (a String), as in BB-D6. The possessions
release carries no offensive rebounds, so only the two team tables, which read the play-by-play
too, have the ``chance`` family. Men play halves
(``p1``, ``p2``); women 10-minute quarters from 2015-16, halves before.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._common import SeasonLoader as _SeasonLoader
from sportsdataverse._common.situational_splits import (
    DEF_SLOTS,
    OFF_SLOTS,
    situation_row_schema,
    situational_lineup,
    situational_player,
    situational_team,
    situational_team_game_schema,
    situational_team_games,
)
from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import _NEEDED, _POSS_PBP_NEEDED
from sportsdataverse.mbb.mbb_team_season_rates import (
    _box_counts,
    _check_league,
    _final_period,
    _league_loaders,
    _no_counts,
    _with_own_box,
    ncaa_possession_rate_rows,
)
from sportsdataverse.mbb.mbb_team_strength import _load_ratings, _ratings

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "COUNT_COLUMNS",
    "mbb_situational_lineup",
    "mbb_situational_player",
    "mbb_situational_team",
    "mbb_situational_team_games",
    "ncaa_situation_rows",
    "ncaa_team_game_counts",
]

_PLAYER = pl.Utf8()
_ROWS = situation_row_schema(_PLAYER)
_TOP_N = 25
_KEY = ["game_id", "period", "possession_number"]
#: The box counts college ``situational_team_games`` carries on its ``all`` and ``garbage`` rows.
COUNT_COLUMNS: tuple[str, ...] = ("fga", "fgm", "fg3a", "fg3m", "fta", "ftm", "oreb", "dreb", "tov")
_COUNT_KEYS = ["season", "game_id", "team_id", "family", "split"]
_COUNTS_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Utf8(),
    "team_id": pl.Int64(),
    "family": pl.Utf8(),
    "split": pl.Utf8(),
    **dict.fromkeys(COUNT_COLUMNS, pl.Int64()),
}
_TEAM_GAMES = {**situational_team_game_schema(), **dict.fromkeys(COUNT_COLUMNS, pl.Int64())}
_PBP_COLUMNS = (
    "season",
    "contest_id",
    "event_team_espn_team_id",
    "is_garbage_time",
    "event_type",
    "event_result",
    "shot_value",
)
#: What :func:`_load` keeps of the play-by-play: those and what a possession's own box reads.
_BOX_PBP_COLUMNS = tuple(dict.fromkeys((*_PBP_COLUMNS, *_NEEDED, *_POSS_PBP_NEEDED)))


def ncaa_team_game_counts(pbp: pl.DataFrame) -> pl.DataFrame:
    """Each team's shots, free throws, rebounds and turnovers per game, whole and with garbage time split out.

    Sums the stats.ncaa.org events by the team that made them (``event_team_espn_team_id``): a
    field goal is a ``shot_value`` 2 or 3 event, a free throw a ``shot_value`` 1 event, made when
    ``event_result`` is ``made``; ``oreb`` / ``dreb`` / ``tov`` count the ``Offensive Rebound`` /
    ``Defensive Rebound`` / ``Turnover`` events (team rebounds and team turnovers included,
    ``Deadball Rebound`` not). The ``garbage`` split is each event's own ``is_garbage_time``
    (bigballR's flag, the one the possessions release carries); an event with no flag is in
    ``all`` only.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows.

    Returns:
        One row per ``(season, game_id, team_id, family, split)``: family ``all`` (split ``all``)
        and family ``garbage`` (``garbage_time``, ``not_garbage_time``, a split with no event of the
        team has no row), with ``game_id`` the stats.ncaa.org contest id (Utf8), ``team_id`` the
        ESPN team id (Int64; an event of a team without one, a non-D1 side, is dropped) and the
        :data:`COUNT_COLUMNS` (Int64). Within a game the two garbage rows add up to the ``all`` row
        when every event is flagged. An empty input returns that schema with zero rows.

    Raises:
        KeyError: If ``pbp`` is missing a column it reads.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
            from sportsdataverse.mbb.mbb_situational import ncaa_team_game_counts
            ncaa_team_game_counts(load_ncaa_mbb_pbp(2026)).filter(split="not_garbage_time").head()
    """
    missing = sorted(set(_PBP_COLUMNS) - set(pbp.columns))
    if missing:
        raise KeyError(f"pbp missing columns: {missing}")
    made = pl.col("event_result") == "made"
    fg, fg3, ft = pl.col("shot_value").is_in([2, 3]), pl.col("shot_value") == 3, pl.col("shot_value") == 1
    kind = pl.col("event_type")
    flags = {
        "fga": fg,
        "fgm": fg & made,
        "fg3a": fg3,
        "fg3m": fg3 & made,
        "fta": ft,
        "ftm": ft & made,
        "oreb": kind == "Offensive Rebound",
        "dreb": kind == "Defensive Rebound",
        "tov": kind == "Turnover",
    }
    gt = pl.col("is_garbage_time").cast(pl.Boolean)
    events = pbp.select(
        pl.col("season").cast(pl.Int64),
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("event_team_espn_team_id").cast(pl.Int64).alias("team_id"),
        pl.when(gt).then(pl.lit("garbage_time")).when(~gt).then(pl.lit("not_garbage_time")).alias("_gt"),
        *[e.fill_null(False).cast(pl.Int64).alias(c) for c, e in flags.items()],
    ).drop_nulls("team_id")
    keys, sums = ["season", "game_id", "team_id"], [pl.col(c).sum() for c in COUNT_COLUMNS]
    whole = events.group_by(keys).agg(sums).with_columns(family=pl.lit("all"), split=pl.lit("all"))
    garbage = (
        events.drop_nulls("_gt")
        .group_by([*keys, "_gt"])
        .agg(sums)
        .rename({"_gt": "split"})
        .with_columns(family=pl.lit("garbage"))
    )
    out = pl.concat([whole, garbage], how="diagonal").select(list(_COUNTS_SCHEMA)).cast(_COUNTS_SCHEMA)
    return out.sort(_COUNT_KEYS)


def _with_counts(team_games: pl.DataFrame, counts: pl.DataFrame) -> pl.DataFrame:
    """``team_games`` with :func:`ncaa_team_game_counts` on its ``all`` and ``garbage`` rows (null on the rest)."""
    for k in _COUNT_KEYS:
        if team_games.schema[k] != counts.schema[k]:
            raise TypeError(f"{k}: {team_games.schema[k]} != {counts.schema[k]}")
    out = team_games.with_row_index("_i").join(counts, on=_COUNT_KEYS, how="left", validate="1:1")
    return out.sort("_i").select(list(_TEAM_GAMES)).cast(_TEAM_GAMES)


def _load_pbp(league: str) -> _SeasonLoader:
    """The stats.ncaa.org pbp loader (the mens core serves wbb too)."""
    if league == "womens":
        from sportsdataverse.wbb.wbb_loaders import load_ncaa_wbb_pbp

        return load_ncaa_wbb_pbp
    from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp

    return load_ncaa_mbb_pbp


def ncaa_situation_rows(
    possessions: pl.DataFrame, schedule: pl.DataFrame, *, league: str = "mens", pbp: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Map ``ncaa_{mbb,wbb}_possessions`` rows onto the situational-splits possession frame.

    Args:
        possessions: ``load_ncaa_mbb_possessions`` / ``load_ncaa_wbb_possessions`` rows.
        schedule: ``load_mbb_schedule`` / ``load_wbb_schedule`` rows (``game_id``, ``neutral_site``).
        league: ``"mens"`` or ``"womens"``.
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows of the same contests, for each
            possession's shots, free throws, turnovers and ``is_second_chance``; null without it.

    Returns:
        One row per possession in
        :func:`~sportsdataverse._common.situational_splits.situation_row_schema` (String player ids).

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``pbp`` has none of the possessions.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_possessions
            from sportsdataverse.mbb.mbb_situational import ncaa_situation_rows
            rows = ncaa_situation_rows(load_ncaa_mbb_possessions(2025), load_mbb_schedule(2025))
    """
    _check_league(league)
    if possessions.height == 0:
        return pl.DataFrame(schema=_ROWS)
    boxed = possessions if pbp is None else _with_own_box(possessions, pbp)
    home_has = pl.col("poss_team") == pl.col("home")
    null_flag, null_count = pl.lit(None, dtype=pl.Boolean), pl.lit(None, dtype=pl.Float64)
    counts = _no_counts() if pbp is None else _box_counts()

    def slots(names: tuple[str, ...], ours: bool) -> list[pl.Expr]:
        own, other = ("home", "away") if ours else ("away", "home")
        return [
            pl.when(home_has).then(pl.col(f"{own}_{i}_player_id")).otherwise(pl.col(f"{other}_{i}_player_id")).alias(s)
            for i, s in enumerate(names, 1)
        ]

    extras = boxed.select(
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("period").cast(pl.Int64),
        pl.col("poss_num").cast(pl.Int64).alias("possession_number"),
        _final_period(league).cast(pl.Int64).alias("reg_periods"),
        (pl.col("is_transition") == 1).alias("is_transition"),
        (pl.col("is_garbage_time") == 1).alias("is_garbage_time"),
        (null_flag if pbp is None else pl.col("is_second_chance")).alias("is_second_chance"),
        (null_count if pbp is None else pl.col("fg3a").cast(pl.Float64)).alias("fg3a"),
        *counts,
        *slots(OFF_SLOTS, ours=True),
        *slots(DEF_SLOTS, ours=False),
    )
    rows = ncaa_possession_rate_rows(possessions, schedule, league=league).drop(c.meta.output_name() for c in counts)
    return rows.join(extras, on=_KEY, how="left", validate="1:1").select(list(_ROWS)).cast(_ROWS)


def _qualified_ratings(released: pl.DataFrame) -> pl.DataFrame:
    """The published ratings of teams with at least half the season's most games (no non-D1 opponent)."""
    keep = pl.col("games") >= 0.5 * pl.col("games").max().over("season")
    return _ratings(released.filter(keep))


def _load(
    seasons: int | list[int], league: str, *, own_box: bool = False
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame | None]:
    """The situation rows, the qualified published ratings and, with ``own_box``, the play-by-play behind the rows' box."""
    _check_league(league)
    load_possessions, _, load_schedule = _league_loaders(league)
    possessions = load_possessions(seasons)
    # the release has some 150 columns: a season of them all does not fit next to the possessions
    pbp = _load_pbp(league)(seasons) if own_box and possessions.height else None
    pbp = pbp.select(_BOX_PBP_COLUMNS) if pbp is not None and pbp.height else None  # no asset: no shots, no chance
    rows = ncaa_situation_rows(possessions, load_schedule(seasons), league=league, pbp=pbp)
    ratings = _qualified_ratings(_load_ratings(league)(seasons)) if rows.height else pl.DataFrame()
    return rows, ratings, pbp


def _check(league: str, top_n: int) -> None:
    _check_league(league)
    if top_n < 1:
        raise ValueError(f"top_n must be at least 1, got {top_n}")


def mbb_situational_team(
    seasons: int | list[int], *, league: str = "mens", top_n: int = _TOP_N, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """College team splits by situation: clutch, period, half, garbage, score, venue, opponent, play type, chance.

    The families and their splits are in :mod:`sportsdataverse._common.situational_splits`; within
    a family the splits add up to the ``all`` row.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
        league: ``"mens"`` or ``"womens"`` (:func:`sportsdataverse.wbb.wbb_situational.wbb_situational_team`).
        top_n: How many of the season's best teams by the published ``adj_em`` are ``vs_top``
            (default 25).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, family, split)`` with the columns of
        :func:`sportsdataverse.nba.nba_situational.nba_situational_team`; ``team_id`` is the ESPN
        team id (Int64). A non-D1 opponent gets no row. A possession with no play-by-play row (rare) is
        in the possessions and points but not in the shots and turnovers, nor in the ``chance``
        family. Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``top_n`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_situational import mbb_situational_team
            mbb_situational_team(2026).filter(split="vs_top").sort("net_rtg", descending=True).head()
    """
    _check(league, top_n)
    rows, ratings, _ = _load(seasons, league, own_box=True)
    out = situational_team(rows, ratings, top_n=top_n)
    return out.to_pandas() if return_as_pandas else out


def mbb_situational_team_games(
    seasons: int | list[int], *, league: str = "mens", top_n: int = _TOP_N, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """College team splits by situation, one game at a time: :func:`mbb_situational_team` per game.

    The same possessions and labels, grouped by game too, so a team-season's rows of a split add
    up to its :func:`mbb_situational_team` row (``games``, ``seconds``, ``poss``, ``opp_poss``,
    ``pts``, ``opp_pts``). The ``opponent`` family keeps the season's top ``top_n``.

    The ``all`` and ``garbage`` rows also carry the team's box counts in that split (the
    :data:`COUNT_COLUMNS`: ``fga``, ``fgm``, ``fg3a``, ``fg3m``, ``fta``, ``ftm``, ``oreb``,
    ``dreb``, ``tov``), from the season's ``ncaa_{mbb,wbb}_pbp`` events through
    :func:`ncaa_team_game_counts`, so a page can show shooting and the four factors with garbage
    time out without summing the events itself. They count the events by the team that made them,
    so their points (``2 * fgm + fg3m + ftm``) can differ from ``pts``, which the possessions
    release credits to the team with the ball, by a basket in some games. The other families' rows
    have null counts, as does a game the pbp release lacks.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
        league: ``"mens"`` or ``"womens"``
            (:func:`sportsdataverse.wbb.wbb_situational.wbb_situational_team_games`).
        top_n: As :func:`mbb_situational_team`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, game_id, family, split)``, the columns of
        :func:`mbb_situational_team` plus ``game_id`` (the stats.ncaa.org contest id) and the nine
        :data:`COUNT_COLUMNS` (Int64); ``games`` is 1. A split the team did not play in the game
        has no row. Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``top_n`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_situational import mbb_situational_team_games
            mbb_situational_team_games(2026).filter(family="score").head()
    """
    _check(league, top_n)
    rows, ratings, pbp = _load(seasons, league, own_box=True)
    out = situational_team_games(rows, ratings, top_n=top_n)
    counts = pl.DataFrame(schema=_COUNTS_SCHEMA) if pbp is None else ncaa_team_game_counts(pbp)
    out = _with_counts(out, counts)
    return out.to_pandas() if return_as_pandas else out


def mbb_situational_player(
    seasons: int | list[int], *, league: str = "mens", top_n: int = _TOP_N, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """College player on-floor splits by situation: the team splits over the possessions each player started.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
        league: ``"mens"`` or ``"womens"``.
        top_n: As :func:`mbb_situational_team`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, player_id, family, split)`` with the columns of
        :func:`sportsdataverse.nba.nba_situational.nba_situational_player`; ``player_id`` is the
        stats.ncaa.org player id (String). Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``top_n`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_situational import mbb_situational_player
            mbb_situational_player(2026).filter(split="clutch").sort("net_rtg_n", descending=True).head()
    """
    _check(league, top_n)
    rows, ratings, _ = _load(seasons, league)
    out = situational_player(rows, ratings, top_n=top_n, player_dtype=_PLAYER)
    return out.to_pandas() if return_as_pandas else out


def mbb_situational_lineup(
    seasons: int | list[int], *, league: str = "mens", top_n: int = _TOP_N, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """College five-man unit splits by situation: the team splits over the possessions each unit started.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
        league: ``"mens"`` or ``"womens"``.
        top_n: As :func:`mbb_situational_team`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, lineup_id, family, split)`` with the columns of
        :func:`sportsdataverse.nba.nba_situational.nba_situational_lineup` (String player ids).
        Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league`` is not ``"mens"`` or ``"womens"``, or ``top_n`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_situational import mbb_situational_lineup
            mbb_situational_lineup(2026).filter(split="not_garbage_time").sort("poss", descending=True).head()
    """
    _check(league, top_n)
    rows, ratings, _ = _load(seasons, league)
    out = situational_lineup(rows, ratings, top_n=top_n, player_dtype=_PLAYER)
    return out.to_pandas() if return_as_pandas else out
