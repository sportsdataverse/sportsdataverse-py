"""Elo ratings of every major-league team since 1871, from Retrosheet's game results.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.mlb.mlb_game_state_constants import ELO_K
from sportsdataverse.mlb.mlb_retrosheet import load_mlb_retrosheet_games
from sportsdataverse.mlb.mlb_retrosheet_files import load_mlb_retrosheet_franchises, load_mlb_retrosheet_game_logs
from sportsdataverse.wexp.elo import EloConfig, _home_gain, elo_ratings

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = ["MLB_RETROSHEET_ELO", "mlb_retrosheet_elo"]

#: ``k`` is the one :func:`sportsdataverse.mlb.mlb_team_elo` uses. ``carryover`` and the margin multiplier were chosen
#: on the games of 1880 to 1960. On those of 1961 to 2026, which had no part in the choice, the log loss is 0.6811,
#: against 0.6903 for home-field advantage alone. ``hfa`` is not used: see ``_HFA_SEASONS``.
MLB_RETROSHEET_ELO = EloConfig(k=ELO_K, carryover=0.67, mov_mult=True)

#: The seasons Retrosheet has only as game logs.
LOG_SEASONS = range(1876, 1895)
#: Home-field advantage in a season is the home teams' record over the ones before it, however many of these there are,
#: plus ``_HFA_PRIOR_GAMES`` games at .540. It was twice as large in the 1890s as it has been since 1910.
_HFA_SEASONS = 10
_HFA_PRIOR_GAMES, _HFA_PRIOR_RATE = 300, 0.54
_NOT_COMPETITIVE = ("exhibition", "allstar")

_SCHEMA = {
    "game_id": pl.Utf8,
    "season": pl.Int64,
    "date": pl.Date,
    "game_type": pl.Utf8,
    "home_team": pl.Utf8,
    "away_team": pl.Utf8,
    "home_franchise": pl.Utf8,
    "away_franchise": pl.Utf8,
    "home_runs": pl.Int64,
    "away_runs": pl.Int64,
    "home_elo_pre": pl.Float64,
    "away_elo_pre": pl.Float64,
    "home_win_prob": pl.Float64,
    "home_elo_post": pl.Float64,
    "away_elo_post": pl.Float64,
}


def _results(games: pl.DataFrame, logs: pl.DataFrame) -> pl.DataFrame:
    """Every competitive game once, in the order played; ``home_margin`` is null for a forfeit."""
    played = games.filter(~pl.col("gametype").is_in(_NOT_COMPETITIVE)).select(
        "season",
        "date",
        game_id=pl.col("gid"),
        game_type=pl.col("gametype"),
        number=pl.col("number").fill_null(0),
        home=pl.col("hometeam"),
        away=pl.col("visteam"),
        home_runs=pl.col("hruns"),
        away_runs=pl.col("vruns"),
        forfeit=pl.col("forfeit").is_not_null(),
    )
    number = pl.col("number").cast(pl.Int64)
    logged = logs.select(
        season=pl.col("date").dt.year().cast(pl.Int64),
        date=pl.col("date"),
        game_id=pl.concat_str("home", pl.col("date").dt.strftime("%Y%m%d"), number.cast(pl.Utf8)),
        game_type=pl.lit("regular"),
        number=number,
        home=pl.col("home"),
        away=pl.col("visitor"),
        home_runs=pl.col("home_score"),
        away_runs=pl.col("visitor_score"),
        forfeit=pl.col("forfeit").is_not_null(),
    ).join(played, on="game_id", how="anti")
    margin = (pl.col("home_runs") - pl.col("away_runs")).cast(pl.Float64)
    return (
        pl.concat([played, logged])
        .unique("game_id", keep="last", maintain_order=True)
        .sort("date", "number", "game_id")
        .with_columns(home_margin=pl.when(~pl.col("forfeit")).then(margin))
    )


def _home_advantage(results: pl.DataFrame, z: float) -> dict[int, float]:
    """Home-field advantage of each season in rating points, from the seasons before it."""
    decided = results.filter(pl.col("home_margin") != 0)
    record = {
        season: (won, played)
        for season, won, played in decided.group_by("season")
        .agg((pl.col("home_margin") > 0).sum().alias("won"), pl.len())
        .iter_rows()
    }
    out = {}
    for season in results["season"].unique():
        before = [record.get(s, (0, 0)) for s in range(season - _HFA_SEASONS, season)]
        won = sum(w for w, _ in before) + _HFA_PRIOR_GAMES * _HFA_PRIOR_RATE
        rate = won / (sum(n for _, n in before) + _HFA_PRIOR_GAMES)
        out[season] = z * math.log10(rate / (1 - rate))
    return out


def _rate(results: pl.DataFrame, club: dict[str, str], config: EloConfig) -> pl.DataFrame:
    """The ratings before and after each of ``results``, a club's own whatever its code that season."""
    walk = results.with_columns(
        home_team=pl.col("home").replace(club),
        away_team=pl.col("away").replace(club),
        # ``results`` is in the order played, which is the order the ratings are walked in.
        week=pl.int_range(pl.len()),
        neutral_site=pl.lit(False),
    )
    advantage = _home_advantage(results, config.z)
    rated = elo_ratings(walk, config, hfa_by_season=advantage)
    gain = [
        0.0 if margin is None else _home_gain(home + advantage[season] - away, p_home, margin, config)
        for season, margin, home, away, p_home in rated.select(
            "season", "home_margin", "home_elo_pre", "away_elo_pre", "p_home"
        ).iter_rows()
    ]
    return rated.with_columns(gain=pl.Series(gain, dtype=pl.Float64)).select(
        "game_id",
        "season",
        "date",
        "game_type",
        home_team="home",
        away_team="away",
        home_franchise="home_team",
        away_franchise="away_team",
        home_runs="home_runs",
        away_runs="away_runs",
        home_elo_pre="home_elo_pre",
        away_elo_pre="away_elo_pre",
        home_win_prob="p_home",
        home_elo_post=pl.col("home_elo_pre") + pl.col("gain"),
        away_elo_post=pl.col("away_elo_pre") - pl.col("gain"),
    )


def mlb_retrosheet_elo(
    games: pl.DataFrame | None = None,
    game_logs: pl.DataFrame | None = None,
    franchises: pl.DataFrame | None = None,
    *,
    config: EloConfig = MLB_RETROSHEET_ELO,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Elo rating of both teams before and after every major-league game since 1871.

    Every regular-season and postseason game counts, Negro League games included. A rating never uses a later result:
    it is what the games before that one say. A club keeps its rating when it changes city, and goes a third of the way
    back to 1500 between one season it plays and the next. A win by more runs counts for more, and home-field advantage
    is set by the home teams' record in the ten seasons before. A forfeited game changes nobody's rating.

    Ratings compare teams that share opponents. The American and National Leagues met only in the World Series before
    1997, and the Negro Leagues' games against them are exhibitions, which are left out: a 1550 there and a 1550 here
    are each that far above their own league's average, not equals. Every team starts at 1500, so a new league (1884,
    1901, 1914) starts out rated as if it were average.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        games (pl.DataFrame | None): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_games`. By default every
            season is fetched; with fewer seasons the ratings start from the first one given.
        game_logs (pl.DataFrame | None): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_game_logs` for the
            seasons ``games`` does not have (1876 to 1894). By default those are fetched, unless ``games`` is given.
        franchises (pl.DataFrame | None): Output of :func:`sportsdataverse.mlb.load_mlb_retrosheet_franchises`, fetched
            by default.
        config (EloConfig): Settings of the rating. ``hfa`` is not used.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per game, in the order played. A suspended game stands at the date it began.

        | col_name | type | description |
        |:---|:---|:---|
        | game_id | Utf8 | Retrosheet game id (home team, date, game of the day). |
        | season | Int64 | Season of the game. |
        | date | Date | Date of the game. |
        | game_type | Utf8 | Retrosheet's kind of game (regular, playoff, worldseries ...). |
        | home_team | Utf8 | Retrosheet code of the home team that season. |
        | away_team | Utf8 | Retrosheet code of the visitors that season. |
        | home_franchise | Utf8 | Code the home team's club has today, or its own code if it is gone. |
        | away_franchise | Utf8 | The same for the visitors. |
        | home_runs | Int64 | Runs of the home team. |
        | away_runs | Int64 | Runs of the visitors. |
        | home_elo_pre | Float64 | Rating of the home team before the game. |
        | away_elo_pre | Float64 | Rating of the visitors before the game. |
        | home_win_prob | Float64 | Chance of a home win those ratings and home-field advantage give. |
        | home_elo_post | Float64 | Rating of the home team after the game. |
        | away_elo_post | Float64 | Rating of the visitors after the game. |

    Raises:
        NoDataError: Retrosheet no longer has a file where it was (404).
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection).

    Example:
        Every game (about 20 downloads)::

            from sportsdataverse.mlb import mlb_retrosheet_elo
            elo = mlb_retrosheet_elo()

        The best teams at the end of a season::

            import polars as pl
            sides = [
                elo.select("season", "date", team=f"{s}_team", rating=f"{s}_elo_post") for s in ("home", "away")
            ]
            last = pl.concat(sides).sort("date").group_by("season", "team", maintain_order=True).last()
            last.sort("rating", descending=True).head(10)

    See Also:
        * `Retrosheet`_ -- the source of the results
        * :func:`sportsdataverse.mlb.mlb_team_elo` -- the same rating for any table of results

    .. _Retrosheet: https://www.retrosheet.org
    """
    if game_logs is None:
        game_logs = load_mlb_retrosheet_game_logs(LOG_SEASONS if games is None else [])
    games = load_mlb_retrosheet_games() if games is None else games
    franchises = load_mlb_retrosheet_franchises() if franchises is None else franchises
    results = _results(games, game_logs)
    if results.height == 0:
        return _output(pl.DataFrame(schema=_SCHEMA), return_as_pandas)
    club = dict(franchises.select("team", "franchise").iter_rows())
    return _output(_rate(results, club, config), return_as_pandas)


def _output(frame: pl.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    if not return_as_pandas:
        return frame
    pandas: pd.DataFrame = _rt._as_pandas(frame)
    return pandas
