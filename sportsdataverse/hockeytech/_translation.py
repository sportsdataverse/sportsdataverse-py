"""What a skater's scoring in one hockey league should be in another the season after.

A skater's rate is multiplied by how much harder or easier it is to score where he is going, and averaged with what
skaters who came from another league usually score there; the more games behind his rate, the more it counts. That usual
rate is raised or lowered by the league he comes from, because a skater sent down from the NHL and one called up from
the ECHL are not the same newcomer. One set of numbers a league covers every pair, so leagues that share few players are
compared through the leagues between them.

``tools/fit_hockey_league_translation.py`` fits the numbers and scores them on moves it did not see
(:doc:`the page on it </architecture/hockey-league-translation>`).
"""

from __future__ import annotations

import json
from functools import lru_cache
from importlib.resources import files
from typing import Any, Literal, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

#: The counts translated; points are their sum.
STATS = ("goals", "assists")

#: Fewest games in the old league, as in the fit.
MIN_GAMES = 20

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "hockey_id": pl.Utf8,
    "player_name": pl.Utf8,
    "position_group": pl.Utf8,
    "season": pl.Int64,
    "to_league": pl.Utf8,
    "from_league": pl.Utf8,
    "games": pl.Int64,
    "goals_per_game": pl.Float64,
    "assists_per_game": pl.Float64,
    "points_per_game": pl.Float64,
    "translated_goals_per_game": pl.Float64,
    "translated_assists_per_game": pl.Float64,
    "translated_points_per_game": pl.Float64,
    "past_moves": pl.Int64,
}


@lru_cache(maxsize=1)
def constants() -> dict[str, Any]:
    """The fitted numbers: per league and stat, and the past moves of each pair of leagues."""
    raw = files("sportsdataverse.hockeytech").joinpath("models", "hockey_league_translation.json").read_text("utf-8")
    fitted: dict[str, Any] = json.loads(raw)
    return fitted


def skater_seasons(crosswalk: pl.DataFrame) -> pl.DataFrame:
    """One row per skater, league and season. Goalies and players with no position in the feed are left out."""
    position = pl.col("position").str.to_uppercase()
    return (
        crosswalk.filter(position.is_not_null() & ~position.str.starts_with("G"))
        .with_columns(
            position_group=pl.when(position.is_in(["D", "LD", "RD"])).then(pl.lit("D")).otherwise(pl.lit("F"))
        )
        .group_by("hockey_id", "league", "season", maintain_order=True)
        .agg(pl.col("player_name", "position_group").first(), pl.col("games", *STATS).sum())
    )


def translate(moves: pl.DataFrame, fitted: dict[str, Any]) -> pl.DataFrame:
    """``moves`` with ``translated_<stat>_per_game`` added.

    It needs ``from_league``, ``to_league``, ``position_group``, ``games`` and ``<stat>_per_game``.
    """
    leagues = [
        {"league": league, "stat": stat, **numbers}
        for league, stats in fitted["leagues"].items()
        for stat, numbers in stats.items()
    ]
    table = pl.DataFrame(leagues)
    for stat in STATS:
        part = table.filter(pl.col("stat") == stat)
        moves = moves.join(
            part.select(from_league="league", level_from="level", source="source"), on="from_league", how="left"
        ).join(part.select(to_league="league", level_to="level", usual_f="F", usual_d="D"), on="to_league", how="left")
        weight = pl.col("games") / (pl.col("games") + fitted["games_of_usual"][stat])
        usual = pl.when(pl.col("position_group") == "D").then(pl.col("usual_d")).otherwise(pl.col("usual_f"))
        moved = pl.col(f"{stat}_per_game") * pl.col("level_to") / pl.col("level_from")
        moves = moves.with_columns(
            (weight * moved + (1 - weight) * usual * pl.col("source")).alias(f"translated_{stat}_per_game")
        ).drop("level_from", "level_to", "source", "usual_f", "usual_d")
    return moves


@overload
def hockey_league_translation(
    crosswalk: pl.DataFrame, league: str, season: int, *, min_games: int = ..., return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...
@overload
def hockey_league_translation(
    crosswalk: pl.DataFrame, league: str, season: int, *, min_games: int = ..., return_as_pandas: Literal[True]
) -> pd.DataFrame: ...
def hockey_league_translation(
    crosswalk: pl.DataFrame,
    league: str,
    season: int,
    *,
    min_games: int = MIN_GAMES,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Translate every skater's scoring last season into what he should score in another league this season.

    The answer is his expected rate if he plays there: his own rate moved to the new league's level, averaged with what
    newcomers usually score there. It does not say whether he will play there, and it does not know his age, his new
    team or his ice time. It is an average over players who did move, and those were chosen by their clubs: a skater
    nobody would have moved should do worse than his number.

    It covers the NHL and 18 of the HockeyTech leagues. The PWHL shares no players with the others, and the ``"chl"``
    feed holds only the Memorial Cup.

    Args:
        crosswalk: What :func:`hockey_player_crosswalk` returned for a range with ``season - 1`` in it, as polars.
        league: League code to translate to, such as ``"ahl"`` or ``"nhl"``.
        season: Season he would play there, as the year it ends in (2027 is 2026-27); the season before is read.
        min_games: Leave out a season of fewer games in the old league.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per skater and league he played in the season before, other than ``league``; most translated points a
        game first.

        |col_name                     |type    |description                                                              |
        |:----------------------------|:-------|:------------------------------------------------------------------------|
        |hockey_id                    |String  |The person, as in the crosswalk.                                         |
        |player_name                  |String  |Name in the old league's feed.                                           |
        |position_group               |String  |F for forwards, D for defensemen.                                        |
        |season                       |Int64   |Season translated to, as the year it ends in.                            |
        |to_league                    |String  |League translated to.                                                    |
        |from_league                  |String  |League he played in the season before.                                   |
        |games                        |Int64   |Regular-season games he played there.                                    |
        |goals_per_game               |Float64 |His goals a game there.                                                  |
        |assists_per_game             |Float64 |His assists a game there.                                                |
        |points_per_game              |Float64 |His points a game there.                                                 |
        |translated_goals_per_game    |Float64 |Goals a game expected in ``to_league``.                                  |
        |translated_assists_per_game  |Float64 |Assists a game expected in ``to_league``.                                |
        |translated_points_per_game   |Float64 |Points a game expected in ``to_league``: the two added up.               |
        |past_moves                   |Int64   |Moves between these two leagues the fit saw. A small number means the    |
        |                             |        |comparison runs through other leagues.                                   |

    Raises:
        ValueError: ``league`` is not one of the leagues covered, or ``crosswalk`` has no such league's season before.

    Example:
        Quick start::

            from sportsdataverse.hockeytech import hockey_league_translation, hockey_player_crosswalk
            players = hockey_player_crosswalk(2026, leagues=["ahl", "ohl", "whl", "qmjhl"])
            nhl = hockey_league_translation(players, "nhl", 2027)
            print(nhl.select("player_name", "from_league", "points_per_game", "translated_points_per_game").head())

        Over a full season::

            import polars as pl
            nhl.with_columns(points_82=82 * pl.col("translated_points_per_game")).head()

        See Also:
            * :func:`hockey_player_crosswalk` -- the matched players this reads
    """
    fitted = constants()
    covered = fitted["leagues"]
    if league not in covered:
        raise ValueError(f"no translation to {league!r}; expected one of {sorted(covered)}")
    before = skater_seasons(crosswalk).filter(
        pl.col("season") == season - 1, pl.col("league") != league, pl.col("league").is_in(list(covered))
    )
    if before.is_empty():
        raise ValueError(f"the crosswalk has no skater of {season - 1}, the season before, in another league covered")
    moves = before.filter(pl.col("games") >= max(min_games, 1)).select(
        "hockey_id",
        "player_name",
        "position_group",
        pl.col("games"),
        season=pl.lit(season),
        to_league=pl.lit(league),
        from_league="league",
        past_moves=pl.col("league").replace_strict({old: fitted["moves"].get(f"{old}>{league}", 0) for old in covered}),
        **{f"{stat}_per_game": pl.col(stat) / pl.col("games") for stat in STATS},
    )
    translated = (
        translate(moves, fitted)
        .with_columns(
            points_per_game=pl.sum_horizontal(f"{stat}_per_game" for stat in STATS),
            translated_points_per_game=pl.sum_horizontal(f"translated_{stat}_per_game" for stat in STATS),
        )
        .select(pl.col(name).cast(dtype) for name, dtype in _SCHEMA.items())
        .sort(["translated_points_per_game", "hockey_id", "from_league"], descending=[True, False, False])
    )
    return _as_pandas(translated) if return_as_pandas else translated
