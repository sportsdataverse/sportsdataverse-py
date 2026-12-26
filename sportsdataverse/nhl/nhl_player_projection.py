"""What an NHL skater should do next season: a weighted average of his last three, pulled toward the league.

This is the simple forecast every later one has to beat. Each season's rate is read against the league rate of that
season, the three seasons are weighted by ice time and by how recent they are, and a number of hours at the league rate
is added, so a short record moves little. Ice time a game is averaged the same way, and games come from the share of
the schedule he played in each season. The result does not know a player's age: older players are over-projected
(:doc:`the page on it </architecture/nhl-player-projections>` has the size of that and the plan for it).

``tools/fit_nhl_player_projection.py`` picks the weights and scores the forecast on seasons it did not see.
"""

from __future__ import annotations

from typing import Literal, NamedTuple, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nhl.nhl_loaders import load_nhl_skater_boxscores

#: The skater boxscores start in 2009-10, and a projection reads three seasons.
FIRST_SEASON = 2013

#: Seasons read before the projected one.
HISTORY_SEASONS = 3

#: Regular-season games a team plays, from the first season of each length, and the two shortened seasons.
SCHEDULE_LENGTHS = {1996: 82, 2027: 84}
SHORT_SEASONS = {2013: 48, 2021: 56}

#: The counting stats projected, as the skater boxscores name them.
STATS = ("goals", "assists", "shots_on_goal", "hits", "blocked_shots")


class Weights(NamedTuple):
    """How far back a rate looks: the weights of two and three seasons ago (last season is 1), and the league's share."""

    two_ago: float
    three_ago: float
    #: Hours of ice time (rates) or games (ice time a game) at the league average added to every skater.
    league: float


#: Per position and stat. Fitted by ``tools/fit_nhl_player_projection.py`` on 2012-13 to 2021-22; scored on 2022-23 to
#: 2025-26, where every rate had a smaller squared error than last season's rate, the plain three-season rate and the
#: league rate (docs/docs/architecture/nhl-player-projections.md has the numbers).
RATE_WEIGHTS: dict[str, dict[str, Weights]] = {
    "F": {
        "goals": Weights(0.7, 0.5, 10.0),
        "assists": Weights(0.6, 0.5, 5.0),
        "shots_on_goal": Weights(0.5, 0.3, 3.0),
        "hits": Weights(0.3, 0.3, 0.5),
        "blocked_shots": Weights(0.6, 0.4, 5.0),
    },
    "D": {
        "goals": Weights(0.8, 0.6, 20.0),
        "assists": Weights(0.6, 0.6, 10.0),
        "shots_on_goal": Weights(0.4, 0.2, 5.0),
        "hits": Weights(0.3, 0.2, 1.0),
        "blocked_shots": Weights(0.4, 0.3, 8.0),
    },
}

#: Ice time a game, same script and seasons. The last weight is in games.
TOI_WEIGHTS: dict[str, Weights] = {"F": Weights(0.1, 0.1, 3.0), "D": Weights(0.1, 0.1, 5.0)}

#: Share of the schedule played: intercept, then the shares of last season, two ago and three ago. Least squares on the
#: same seasons; a skater who left the league counts as 0, so the projection carries the chance that he does not play.
GAMES_COEFFICIENTS: dict[str, tuple[float, float, float, float]] = {
    "F": (0.0757, 0.7586, 0.0856, -0.0660),
    "D": (0.0706, 0.7570, 0.1059, -0.0762),
}

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "season": pl.Int64,
    "player_id": pl.Int64,
    "player_name": pl.Utf8,
    "team_abbrev": pl.Utf8,
    "position_group": pl.Utf8,
    "last_season": pl.Int64,
    "prior_toi": pl.Float64,
    "games": pl.Float64,
    "toi_per_game": pl.Float64,
    "toi": pl.Float64,
    "goals": pl.Float64,
    "assists": pl.Float64,
    "points": pl.Float64,
    "shots_on_goal": pl.Float64,
    "hits": pl.Float64,
    "blocked_shots": pl.Float64,
    "goals_per_60": pl.Float64,
    "assists_per_60": pl.Float64,
    "points_per_60": pl.Float64,
    "shots_on_goal_per_60": pl.Float64,
    "hits_per_60": pl.Float64,
    "blocked_shots_per_60": pl.Float64,
}


def scheduled_games(season: int) -> int:
    """Regular-season games a team plays: 84 from 2026-27, 82 before (and 48 and 56 in 2012-13 and 2020-21)."""
    return SHORT_SEASONS.get(season) or SCHEDULE_LENGTHS[max(first for first in SCHEDULE_LENGTHS if first <= season)]


def skater_seasons(boxscores: pl.DataFrame) -> pl.DataFrame:
    """One row per skater and regular season: games, hours of ice time, share of the schedule, counts and position."""
    minutes = pl.col("toi").str.extract(r"^(\d+):\d+$", 1).cast(pl.Int64)
    seconds = pl.col("toi").str.extract(r"^\d+:(\d+)$", 1).cast(pl.Int64)
    regular = boxscores.filter(pl.col("game_id") // 10_000 % 100 == 2).with_columns(
        season=pl.col("season").cast(pl.Int64) % 10_000,
        player_id=pl.col("player_id").cast(pl.Int64),
        hours=(minutes * 60 + seconds) / 3600,
    )
    # The mean over the league, because the season stopped at 68 to 71 games a team in 2019-20.
    team_games = regular.group_by("season").agg(
        team_games=pl.struct("game_id", "team_id").n_unique() / pl.col("team_id").n_unique()
    )
    return (
        regular.sort("game_id")
        .group_by("season", "player_id")
        .agg(
            pl.col("player_name").last(),
            pl.col("team_abbrev").last(),
            position_group=pl.when((pl.col("position") == "D").mean() > 0.5).then(pl.lit("D")).otherwise(pl.lit("F")),
            gp=pl.len().cast(pl.Float64),
            hours=pl.col("hours").sum(),
            **{stat: pl.col(stat).cast(pl.Float64).sum() for stat in STATS},
        )
        .join(team_games, on="season")
        .with_columns(share=(pl.col("gp") / pl.col("team_games")).clip(0.0, 1.0))
        .drop("team_games")
        .sort("season", "player_id")
    )


def _weighted(column: str, weights: Weights) -> pl.Expr:
    """Sum of ``column`` over a skater's seasons, each at the weight of how long ago it was."""
    by_lag = {1: 1.0, 2: weights.two_ago, 3: weights.three_ago}
    return (pl.col(column) * pl.col("lag").replace_strict(by_lag, return_dtype=pl.Float64)).sum()


def _project_group(history: pl.DataFrame, group: str) -> pl.DataFrame:
    """The projection of one position's skaters; ``history`` holds their last three seasons and ``lag``."""
    rates = {f"{stat}_per_60": pl.col(stat).sum() / pl.col("hours").sum() for stat in STATS}
    league = history.group_by("lag").agg(toi_per_game=pl.col("hours").sum() / pl.col("gp").sum(), **rates)
    last = {row["lag"]: row for row in league.iter_rows(named=True)}.get(1)
    if last is None:  # nobody at this position played last season
        return pl.DataFrame(schema=_SCHEMA)
    # A count over the league's rate that season is in hours of league-average play, so seasons can be added up.
    indexed = history.join(
        league.select("lag", **{f"league_{stat}": pl.col(f"{stat}_per_60") for stat in STATS}), on="lag"
    ).with_columns(**{f"index_{stat}": pl.col(stat) / pl.col(f"league_{stat}") for stat in STATS})
    toi = TOI_WEIGHTS[group]
    per_60 = {
        f"{stat}_per_60": last[f"{stat}_per_60"]
        * (_weighted(f"index_{stat}", weights) + weights.league)
        / (_weighted("hours", weights) + weights.league)
        for stat, weights in RATE_WEIGHTS[group].items()
    }
    intercept, *shares = GAMES_COEFFICIENTS[group]
    share = pl.lit(intercept)
    for lag, coefficient in enumerate(shares, start=1):
        share = share + coefficient * pl.col("share").filter(pl.col("lag") == lag).sum()
    return (
        indexed.sort("lag")
        .group_by("player_id")
        .agg(
            pl.col("player_name", "team_abbrev", "position_group").first(),
            last_season=pl.col("season").max(),
            prior_toi=pl.col("hours").sum(),
            share=share.clip(0.0, 1.0),
            toi_per_game=60
            * (_weighted("hours", toi) + toi.league * last["toi_per_game"])
            / (_weighted("gp", toi) + toi.league),
            **per_60,
        )
    )


def project_skaters(seasons: pl.DataFrame, season: int, *, season_games: int | None = None) -> pl.DataFrame:
    """The projection itself, from :func:`skater_seasons` rows; only the three seasons before ``season`` are read."""
    history = (
        seasons.filter(pl.col("season").is_between(season - HISTORY_SEASONS, season - 1))
        .with_columns(lag=season - pl.col("season"))
        # a skater is one position throughout: the one he played most recently
        .with_columns(position_group=pl.col("position_group").sort_by("lag").first().over("player_id"))
    )
    games = scheduled_games(season) if season_games is None else season_games
    parts = [
        _project_group(part, str(group))
        for (group,), part in history.partition_by("position_group", as_dict=True).items()
    ]
    parts = [part for part in parts if part.height]
    if not parts:
        return pl.DataFrame(schema=_SCHEMA)
    return (
        pl.concat(parts)
        .with_columns(season=pl.lit(season), games=pl.col("share") * games)
        .with_columns(toi=pl.col("games") * pl.col("toi_per_game") / 60)
        .with_columns(**{stat: pl.col(f"{stat}_per_60") * pl.col("toi") for stat in STATS})
        .with_columns(
            points=pl.col("goals") + pl.col("assists"),
            points_per_60=pl.col("goals_per_60") + pl.col("assists_per_60"),
        )
        .select(pl.col(name).cast(dtype) for name, dtype in _SCHEMA.items())
        .sort(["points", "player_id"], descending=[True, False])
    )


@overload
def nhl_player_projection(
    season: int,
    *,
    boxscores: pl.DataFrame | None = ...,
    season_games: int | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_player_projection(
    season: int,
    *,
    boxscores: pl.DataFrame | None = ...,
    season_games: int | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_player_projection(
    season: int,
    *,
    boxscores: pl.DataFrame | None = None,
    season_games: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Project every NHL skater's regular season from his last three.

    A skater's goals, assists, shots, hits and blocked shots per 60 minutes are averaged over the last three seasons,
    the latest counting most, and pulled toward the league rate at his position; games and ice time are projected the
    same way. Only seasons before ``season`` are read. It does not know a player's age, his new team or an injury, and
    it runs high for players past 28. Skaters with no NHL game in the three seasons (rookies) have no row. Goalies are
    not projected.

    Args:
        season: Season to project, as the year it ends in (2027 is 2026-27); 2013 or later.
        boxscores: Skater boxscores of the three seasons before it, as :func:`load_nhl_skater_boxscores` returns them.
            Loaded when not given.
        season_games: Games a team plays that season. The NHL schedule's length when not given.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per skater, most projected points first.

        |col_name              |type    |description                                                              |
        |:---------------------|:-------|:------------------------------------------------------------------------|
        |season                |Int64   |Season projected, as the year it ends in.                                |
        |player_id             |Int64   |NHL player id.                                                           |
        |player_name           |String  |Player name.                                                             |
        |team_abbrev           |String  |Team of his latest game, which may not be next season's.                 |
        |position_group        |String  |F for forwards, D for defensemen.                                        |
        |last_season           |Int64   |Latest season he played in.                                              |
        |prior_toi             |Float64 |Hours of ice time in the three seasons read: how much record there is.   |
        |games                 |Float64 |Games projected, with the chance that he does not play counted in.       |
        |toi_per_game          |Float64 |Minutes of ice time a game.                                              |
        |toi                   |Float64 |Hours of ice time in the season.                                         |
        |goals                 |Float64 |Goals projected for the season.                                          |
        |assists               |Float64 |Assists projected for the season.                                        |
        |points                |Float64 |Goals plus assists.                                                      |
        |shots_on_goal         |Float64 |Shots on goal projected for the season.                                  |
        |hits                  |Float64 |Hits projected for the season.                                           |
        |blocked_shots         |Float64 |Blocked shots projected for the season.                                  |
        |goals_per_60          |Float64 |Goals per 60 minutes of his ice time.                                    |
        |assists_per_60        |Float64 |Assists per 60 minutes of his ice time.                                  |
        |points_per_60         |Float64 |Points per 60 minutes of his ice time.                                   |
        |shots_on_goal_per_60  |Float64 |Shots on goal per 60 minutes of his ice time.                            |
        |hits_per_60           |Float64 |Hits per 60 minutes of his ice time.                                     |
        |blocked_shots_per_60  |Float64 |Blocked shots per 60 minutes of his ice time.                            |

    Raises:
        ValueError: ``season`` is before 2013, or ``boxscores`` has no game of the season before it.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_player_projection

            projection = nhl_player_projection(2027)
            print(projection.select("player_name", "games", "goals", "assists", "points").head(10))

        Best shooters by rate, among skaters with a real record::

            projection.filter(pl.col("prior_toi") > 40).sort("shots_on_goal_per_60", descending=True).head()

        See Also:
            * `fastRhockey`_ -- the R package for NHL and PWHL data

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    if season < FIRST_SEASON:
        raise ValueError(f"season must be {FIRST_SEASON} or later: the boxscores start in 2010 and three are read")
    if boxscores is None:
        boxscores = load_nhl_skater_boxscores(range(season - HISTORY_SEASONS, season))
    seasons = skater_seasons(boxscores)
    if seasons.filter(pl.col("season") == season - 1).is_empty():
        raise ValueError(f"no regular-season boxscores of {season - 1}, the season before the one projected")
    projection = project_skaters(seasons, season, season_games=season_games)
    return _as_pandas(projection) if return_as_pandas else projection
