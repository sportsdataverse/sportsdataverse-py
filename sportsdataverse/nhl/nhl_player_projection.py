"""What an NHL skater should do next season: a weighted average of his last three, pulled toward the league.

This is the simple forecast every later one has to beat. Each season's rate is read against the league rate of that
season, the three seasons are weighted by ice time and by how recent they are, and a number of hours at the league rate
is added, so a short record moves little. Ice time a game is averaged the same way. Games come from how much he played
in the last two seasons and at the end of the last one, his place in the lineup and his age. The rates do not know his
age: older players are over-projected
(:doc:`the page on it </architecture/nhl-player-projections>` has the size of that and the plan for it).

``tools/fit_nhl_player_projection.py`` picks the weights and scores the forecast on seasons it did not see.
"""

from __future__ import annotations

from typing import Literal, NamedTuple, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nhl.nhl_loaders import load_nhl_skater_boxscores
from sportsdataverse.nhl.nhl_stats_rest import nhl_stats_rest_skater_report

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

#: Days at the end of a season whose games show who was healthy and in the lineup.
LATE_DAYS = 30
#: The age, in whole years on October 1, that the age terms are counted from; also taken when an age is not known.
AGE_CENTER = 26

#: Log odds of a game of the schedule being played, per position: intercept, share of last season's and of the season
#: before's schedule, share of last season's final 30 days, ice time a game over his position's (his latest season),
#: whether he played last season, and tens of years from ``AGE_CENTER`` and their square. Same script and seasons; a
#: skater who left the league counts as 0, so the projection carries the chance that he does not play.
GAMES_COEFFICIENTS: dict[str, tuple[float, ...]] = {
    "F": (-5.177, 1.731, 0.698, 0.653, 2.628, 1.454, -1.223, 0.011),
    "D": (-5.258, 2.124, 0.785, 0.297, 2.641, 1.403, -1.198, 0.001),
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
    """One row per skater and regular season: games, ice time, shares of the schedule and its end, counts, position."""
    minutes = pl.col("toi").str.extract(r"^(\d+):\d+$", 1).cast(pl.Int64)
    seconds = pl.col("toi").str.extract(r"^\d+:(\d+)$", 1).cast(pl.Int64)
    regular = boxscores.filter(pl.col("game_id") // 10_000 % 100 == 2).with_columns(
        season=pl.col("season").cast(pl.Int64) % 10_000,
        player_id=pl.col("player_id").cast(pl.Int64),
        date=pl.col("game_date").cast(pl.String).str.slice(0, 10).str.to_date(),
        hours=(minutes * 60 + seconds) / 3600,
    )
    late = pl.col("date") > pl.col("date").max().over("season") - pl.duration(days=LATE_DAYS)
    regular = regular.with_columns(late=late)
    # The mean over the league, because the season stopped at 68 to 71 games a team in 2019-20.
    a_game = pl.struct("game_id", "team_id")
    team_games = regular.group_by("season").agg(
        team_games=a_game.n_unique() / pl.col("team_id").n_unique(),
        late_games=a_game.filter(pl.col("late")).n_unique() / pl.col("team_id").filter(pl.col("late")).n_unique(),
    )
    return (
        regular.sort("date", "game_id")
        .group_by("season", "player_id")
        .agg(
            pl.col("player_name").last(),
            pl.col("team_abbrev").last(),
            position_group=pl.when((pl.col("position") == "D").mean() > 0.5).then(pl.lit("D")).otherwise(pl.lit("F")),
            gp=pl.len().cast(pl.Float64),
            late=pl.col("late").sum().cast(pl.Float64),
            hours=pl.col("hours").sum(),
            **{stat: pl.col(stat).cast(pl.Float64).sum() for stat in STATS},
        )
        .join(team_games, on="season")
        .with_columns(
            share=(pl.col("gp") / pl.col("team_games")).clip(0.0, 1.0),
            late=(pl.col("late") / pl.col("late_games")).clip(0.0, 1.0),
        )
        .drop("team_games", "late_games")
        .sort("season", "player_id")
    )


def _weighted(column: str, weights: Weights) -> pl.Expr:
    """Sum of ``column`` over a skater's seasons, each at the weight of how long ago it was."""
    by_lag = {1: 1.0, 2: weights.two_ago, 3: weights.three_ago}
    return (pl.col(column) * pl.col("lag").replace_strict(by_lag, return_dtype=pl.Float64)).sum()


def _of_lag(column: str, lag: int) -> pl.Expr:
    """``column`` of a skater's season ``lag`` years ago, 0 when he did not play it."""
    return pl.col(column).filter(pl.col("lag") == lag).sum()


def _index(stat: str) -> pl.Expr:
    """``stat`` over the league's rate, 0 when the skater has none, so a season without any in the league is 0 too."""
    return pl.when(pl.col(stat) == 0).then(0.0).otherwise(pl.col(stat) / pl.col(f"league_{stat}"))


def games_terms(role: pl.Expr) -> list[pl.Expr]:
    """What the games of a skater depend on, in the order of ``GAMES_COEFFICIENTS`` after the intercept."""
    age = (pl.col("age").first().fill_null(AGE_CENTER) - AGE_CENTER) / 10
    return [
        _of_lag("share", 1).alias("share_1"),
        _of_lag("share", 2).alias("share_2"),
        _of_lag("late", 1).alias("late_1"),
        role.alias("role"),
        (pl.col("lag") == 1).any().cast(pl.Float64).alias("played_1"),
        age.alias("age_10"),
        (age**2).alias("age_10_squared"),
    ]


def _project_group(history: pl.DataFrame, group: str) -> pl.DataFrame:
    """The projection of one position's skaters; ``history`` holds their last three seasons and ``lag``."""
    rates = {f"{stat}_per_60": pl.col(stat).sum() / pl.col("hours").sum() for stat in STATS}
    league = history.group_by("lag").agg(toi_per_game=pl.col("hours").sum() / pl.col("gp").sum(), **rates)
    last = {row["lag"]: row for row in league.iter_rows(named=True)}.get(1)
    if last is None:  # nobody at this position played last season
        return pl.DataFrame(schema=_SCHEMA)
    # A count over the league's rate that season is in hours of league-average play, so seasons can be added up.
    indexed = history.join(
        league.select(
            "lag", league_toi="toi_per_game", **{f"league_{stat}": pl.col(f"{stat}_per_60") for stat in STATS}
        ),
        on="lag",
    ).with_columns(**{f"index_{stat}": _index(stat) for stat in STATS})
    toi = TOI_WEIGHTS[group]
    per_60 = {
        f"{stat}_per_60": last[f"{stat}_per_60"]
        * (_weighted(f"index_{stat}", weights) + weights.league)
        / (_weighted("hours", weights) + weights.league)
        for stat, weights in RATE_WEIGHTS[group].items()
    }
    intercept, *coefficients = GAMES_COEFFICIENTS[group]
    role = (pl.col("hours") / pl.col("gp") / pl.col("league_toi")).first()  # sorted by lag: his latest season
    odds = sum((c * term for c, term in zip(coefficients, games_terms(role), strict=True)), pl.lit(intercept))
    return (
        indexed.sort("lag")
        .group_by("player_id")
        .agg(
            pl.col("player_name", "team_abbrev", "position_group").first(),
            last_season=pl.col("season").max(),
            prior_toi=pl.col("hours").sum(),
            share=1 / (1 + (-odds).exp()),
            toi_per_game=60
            * (_weighted("hours", toi) + toi.league * last["toi_per_game"])
            / (_weighted("gp", toi) + toi.league),
            **per_60,
        )
    )


def skater_bios(first: int, last: int) -> pl.DataFrame:
    """Every skater of the seasons ``first`` to ``last``: id, full name, position and birth date, 100 a request."""
    # The host answers 400 (CANONICAL_ORDER) unless the parameters and the season bounds come in this order.
    seasons = f"seasonId<={last - 1}{last} and seasonId>={first - 1}{first}"
    pages: list[pl.DataFrame] = []
    while not pages or pages[-1].height == 100:
        page = nhl_stats_rest_skater_report(
            report="bios",
            isAggregate="true",
            isGame="false",
            start=100 * len(pages),
            limit=100,
            sort='[{"property":"playerId","direction":"ASC"}]',
            cayenneExp=f"gameTypeId=2 and {seasons}",
        )
        pages.append(page.select("player_id", "skater_full_name", "position_code", pl.col("birth_date").str.to_date()))
    return pl.concat(pages)


def ages(births: pl.DataFrame, season: int) -> pl.DataFrame:
    """``player_id`` and ``age``: whole years on October 1 of the season that ends in ``season``."""
    birth = pl.col("birth_date")
    not_yet = (birth.dt.month() > 10) | ((birth.dt.month() == 10) & (birth.dt.day() > 1))
    return births.unique("player_id", maintain_order=True).select(
        pl.col("player_id").cast(pl.Int64), age=season - 1 - birth.dt.year() - not_yet.cast(pl.Int64)
    )


def project_skaters(
    seasons: pl.DataFrame, season: int, known_ages: pl.DataFrame, *, season_games: int | None = None
) -> pl.DataFrame:
    """The projection itself, from :func:`skater_seasons` rows of the three seasons before ``season`` and :func:`ages`."""
    history = (
        seasons.filter(pl.col("season").is_between(season - HISTORY_SEASONS, season - 1))
        .with_columns(lag=season - pl.col("season"))
        # a skater is one position throughout: the one he played most recently
        .with_columns(position_group=pl.col("position_group").sort_by("lag").first().over("player_id"))
        .join(known_ages, on="player_id", how="left")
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
    births: pl.DataFrame | None = ...,
    season_games: int | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_player_projection(
    season: int,
    *,
    boxscores: pl.DataFrame | None = ...,
    births: pl.DataFrame | None = ...,
    season_games: int | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_player_projection(
    season: int,
    *,
    boxscores: pl.DataFrame | None = None,
    births: pl.DataFrame | None = None,
    season_games: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Project every NHL skater's regular season from his last three.

    A skater's goals, assists, shots, hits and blocked shots per 60 minutes are averaged over the last three seasons,
    the latest counting most, and pulled toward the league rate at his position; ice time a game is projected the same
    way. Games come from how much he played in the last two seasons and in the last month of the latest, his ice time a
    game and his age. Only seasons before ``season`` are read. It does not know his new team, an injury or a retirement,
    and its rates do not know his age, so they run high for players past 28. Skaters with no NHL game in the three
    seasons (rookies) have no row. Goalies are not projected.

    Args:
        season: Season to project, as the year it ends in (2027 is 2026-27); 2013 or later.
        boxscores: Skater boxscores of the three seasons before it, as :func:`load_nhl_skater_boxscores` returns them.
            Loaded when not given.
        births: ``player_id`` and ``birth_date`` (Date) of the skaters. Read from the NHL's bios report when not
            given, which takes about 15 requests; a skater missing from it counts as 26.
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
        AssetFetchError: the boxscores or the bios report could not be read.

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
    if births is None:
        births = skater_bios(season - HISTORY_SEASONS, season - 1)
    projection = project_skaters(seasons, season, ages(births, season), season_games=season_games)
    return _as_pandas(projection) if return_as_pandas else projection
