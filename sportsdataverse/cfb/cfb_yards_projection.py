"""Next-game passing, rushing and receiving yards for college football teams and players.

A team's passing and rushing yards come from a linear fit on its own average so far, what its opponent
has allowed so far (both pulled toward the league average), the gap between the two teams' ratings, and
home field. Each player then gets a recency-weighted share of his team's attempts, carries or catches,
times his yards per try (pulled toward the league average), scaled so that the players and a small
"anyone else" share add up to the team's number.

Every projection uses only games that kicked off earlier and the ratings through the week before, so the
same call answers "next week" and "what would it have said then".

Fitted on 2021 to 2024 and scored once on 2,424 team-games of 2025 and 2026. Squared error against the
season average: team passing 5,765 to 6,499, team rushing 4,896 to 6,029, player passing 8,514 to 10,788,
rushing 1,322 to 1,466, receiving 1,177 to 1,248; each beat the average in both seasons. The team ranges
held 82.7% and 81.8% of results. The player range is for a player who gets a line in the game: it held
78.0% (passing), 78.7% (rushing) and 79.9% (receiving) on 2016 to 2019. About one scored player in six had
no line, and no injury news is used, so say "if he plays" beside a player range. The settings and their
seasons are in ``models/cfb_yards_projection.json``, written by ``tools/models/cfb_yards_projection/fit.py``.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Sequence
from functools import lru_cache
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.cfb.cfb_loaders import load_cfb_player_box, load_cfb_ratings_weekly, load_cfb_schedule

__all__ = ["project_cfb_yards"]

_PARAMS_PATH = Path(__file__).resolve().parent / "models" / "cfb_yards_projection.json"

#: Earlier games a team, and its opponent, need before they are projected.
_MIN_PRIOR_GAMES = 3


class _Category(NamedTuple):
    volume: str  # box score column a player's share is taken from
    yards: str
    team_yards: str  # the team total his yards are scaled to
    min_share: float  # smallest season share of the team's volume that is projected


_CATEGORIES: dict[str, _Category] = {
    "passing": _Category("_attempts", "passingYards", "passing_yards", 0.25),
    "rushing": _Category("rushingAttempts", "rushingYards", "rushing_yards", 0.10),
    "receiving": _Category("receptions", "receivingYards", "passing_yards", 0.10),
}
_NOT_PLAYED = ("STATUS_CANCELED", "STATUS_POSTPONED")
_TEAM_YARDS = ("passing_yards", "rushing_yards")

_Line = tuple[float, float]  # a player's (volume, yards) in one game

_TEAM_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64(),
    "week": pl.Int64(),
    "game_id": pl.Int64(),
    "team_id": pl.Int64(),
    "opponent_id": pl.Int64(),
    "stat": pl.String(),
    "season_average": pl.Float64(),
    "projection": pl.Float64(),
    "low": pl.Int64(),
    "high": pl.Int64(),
}
_PLAYER_SCHEMA: dict[str, pl.PolarsDataType] = {
    "season": pl.Int64(),
    "week": pl.Int64(),
    "game_id": pl.Int64(),
    "team_id": pl.Int64(),
    "opponent_id": pl.Int64(),
    "athlete_id": pl.Int64(),
    "athlete_name": pl.String(),
    "stat": pl.String(),
    "games": pl.Int64(),
    "season_average": pl.Float64(),
    "projection": pl.Float64(),
    "low_if_plays": pl.Int64(),
    "high_if_plays": pl.Int64(),
}


class _TeamGame(NamedTuple):
    """One team's side of a game: its box score, or an empty one when the game has not been played."""

    season: int
    week: int
    game_id: int
    team_id: int
    opponent_id: int
    home: int  # 1 home, -1 away, 0 neutral
    projectable: bool  # regular season, both teams FBS
    rating: float | None
    opponent_rating: float | None
    lines: dict[str, dict[int, _Line]]
    totals: dict[str, float]  # empty unless both teams' box scores are complete


class _ProjectionRow(NamedTuple):
    game: _TeamGame
    history: Sequence[_TeamGame]
    allowed: Sequence[_TeamGame]


class _PlayerHistory(NamedTuple):
    """A team's players in one category over its earlier games (rows, oldest first)."""

    athlete_ids: np.ndarray
    volume: np.ndarray
    yards: np.ndarray
    has_line: np.ndarray
    projected: np.ndarray  # played in one of the last two games, with a large enough share


@lru_cache(maxsize=1)
def _load_params() -> dict[str, Any]:
    params: dict[str, Any] = json.loads(_PARAMS_PATH.read_text(encoding="utf-8"))
    return params


def _number(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.Float64, strict=False).fill_null(0.0)


def _box_lines(player_box: pl.DataFrame) -> dict[tuple[int, int], dict[str, dict[int, _Line]]]:
    """``(game_id, team_id)`` -> category -> athlete -> (volume, yards)."""
    box = player_box.with_columns(
        pl.col("completions/passingAttempts").str.split("/").list.get(1, null_on_oob=True).alias("_attempts")
    )
    out: dict[tuple[int, int], dict[str, dict[int, _Line]]] = defaultdict(lambda: {c: {} for c in _CATEGORIES})
    for name, category in _CATEGORIES.items():
        rows = box.filter(pl.col("category") == name).select(
            "game_id", "team_id", "athlete_id", _number(category.volume).alias("v"), _number(category.yards).alias("y")
        )
        for game_id, team_id, athlete_id, volume, yards in rows.iter_rows():
            out[game_id, team_id][name][athlete_id] = (volume, yards)
    return dict(out)


def _totals(lines: dict[str, dict[int, _Line]]) -> dict[str, float]:
    totals = {f"{c}_volume": sum(line[0] for line in lines[c].values()) for c in _CATEGORIES}
    return totals | {f"{c}_yards": sum(line[1] for line in lines[c].values()) for c in ("passing", "rushing")}


def _team_games(schedule: pl.DataFrame, player_box: pl.DataFrame, ratings_weekly: pl.DataFrame) -> list[_TeamGame]:
    """Both sides of every game, in kickoff order (the two sides of a game are neighbours)."""
    boxes = _box_lines(player_box)
    ratings = {
        (season, team_id, week): net
        for season, team_id, week, net in ratings_weekly.select(
            "season", "team_id", "through_week", "adj_net"
        ).iter_rows()
    }
    empty: dict[str, dict[int, _Line]] = {c: {} for c in _CATEGORIES}
    out: list[_TeamGame] = []
    games = (
        schedule.filter(pl.col("completed").fill_null(False) | ~pl.col("status").fill_null("").is_in(_NOT_PLAYED))
        .drop_nulls(["game_id", "home_id", "away_id", "week", "start_date"])
        .unique("game_id")
    )
    for game in games.sort("start_date", "game_id").iter_rows(named=True):
        home_id, away_id = game["home_id"], game["away_id"]
        lines = {t: boxes.get((game["game_id"], t), empty) for t in (home_id, away_id)}
        # a box score missing a category for either team is not a real zero
        complete = bool(game["completed"]) and all(all(side.values()) for side in lines.values())
        fbs = game["home_division"] == "fbs" and game["away_division"] == "fbs"
        for team_id, opponent_id, home in ((home_id, away_id, 1), (away_id, home_id, -1)):
            before = game["week"] - 1
            out.append(
                _TeamGame(
                    season=game["season"],
                    week=game["week"],
                    game_id=game["game_id"],
                    team_id=team_id,
                    opponent_id=opponent_id,
                    home=0 if game["neutral_site"] else home,
                    projectable=fbs and game["season_type"] == "regular",
                    rating=ratings.get((game["season"], team_id, before)),
                    opponent_rating=ratings.get((game["season"], opponent_id, before)),
                    lines=lines[team_id],
                    totals=_totals(lines[team_id]) if complete else {},
                )
            )
    return out


def _projection_rows(games: Sequence[_TeamGame]) -> list[_ProjectionRow]:
    """The team-games that can be projected, each with only the games that came before it."""
    offense: dict[tuple[int, int], list[_TeamGame]] = defaultdict(list)
    defense: dict[tuple[int, int], list[_TeamGame]] = defaultdict(list)
    out: list[_ProjectionRow] = []
    for i in range(0, len(games), 2):
        for game in games[i : i + 2]:
            history, allowed = offense[game.season, game.team_id], defense[game.season, game.opponent_id]
            enough = min(len(history), len(allowed)) >= _MIN_PRIOR_GAMES
            if game.projectable and enough and game.rating is not None and game.opponent_rating is not None:
                out.append(_ProjectionRow(game, tuple(history), tuple(allowed)))
        for game in games[i : i + 2]:
            if game.totals:
                offense[game.season, game.team_id].append(game)
                defense[game.season, game.opponent_id].append(game)
    return out


def _team_features(
    rows: Sequence[_ProjectionRow], stat: str, prior_games: float, league_average: float
) -> np.ndarray[tuple[int, int], np.dtype[np.float64]]:
    """One float64 row per eligible team, in the fitted coefficient order.

    Eligibility excludes missing ratings and insufficient team or opponent
    history. Incomplete box scores never contribute zeroes to either average.
    The columns are intercept, own average, opponent allowance, rating gap
    and home field, even for an empty set of eligible games.
    """

    def average(games: Iterable[_TeamGame]) -> float:
        values = [game.totals[stat] for game in games]
        return (sum(values) + prior_games * league_average) / (len(values) + prior_games)

    features: np.ndarray[tuple[int, int], np.dtype[np.float64]] = np.empty((len(rows), 5), dtype=np.float64)
    for i, row in enumerate(rows):
        features[i] = (
            1.0,
            average(row.history),
            average(row.allowed),
            (row.game.rating or 0.0) - (row.game.opponent_rating or 0.0),
            row.game.home,
        )
    return features


def _player_history(row: _ProjectionRow, category: str) -> _PlayerHistory:
    lines = [game.lines[category] for game in row.history]
    ids = sorted({athlete_id for line in lines for athlete_id in line})
    volume = np.array([[line.get(a, (0.0, 0.0))[0] for a in ids] for line in lines])
    yards = np.array([[line.get(a, (0.0, 0.0))[1] for a in ids] for line in lines])
    has_line = np.array([[a in line for a in ids] for line in lines])
    athlete_ids = np.array(ids)
    share = volume.sum(0) / max(volume.sum(), 1)
    # ESPN gives a team line (kneel-downs, spikes) an id below zero
    projected = (athlete_ids > 0) & has_line[-2:].any(0) & (share >= _CATEGORIES[category].min_share)
    return _PlayerHistory(athlete_ids, volume, yards, has_line, projected)


def _split_team_yards(
    players: _PlayerHistory,
    team_yards: float,
    *,
    decay: float,
    other_volume: float,
    prior_volume: float,
    yards_per_try: float,
) -> np.ndarray:
    """Each player's part of ``team_yards``; the parts and an "anyone else" part add up to it."""
    weights = decay ** np.arange(len(players.volume) - 1, -1, -1)
    recent = weights @ players.volume
    total = recent.sum() + other_volume
    rate = (players.yards.sum(0) + prior_volume * yards_per_try) / (players.volume.sum(0) + prior_volume)
    parts = recent / total * np.maximum(rate, 0.0)
    split: np.ndarray = team_yards * parts / (parts.sum() + other_volume / total * yards_per_try)
    return split


def _range(projection: np.ndarray, band: dict[str, list[float]]) -> tuple[np.ndarray, np.ndarray]:
    """The middle 80% of past errors around ``projection``, by size of projection."""
    low, high = (projection + np.interp(projection, band["mid"], band[side]) for side in ("lo", "hi"))
    return low, high


def _names(player_box: pl.DataFrame) -> dict[int, str]:
    named = player_box.select("athlete_id", "athlete_name").drop_nulls().unique("athlete_id", keep="last")
    return dict(named.iter_rows())


def _project_teams(rows: Sequence[_ProjectionRow], params: dict[str, Any]) -> dict[str, np.ndarray]:
    out: dict[str, np.ndarray] = {}
    for stat in _TEAM_YARDS:
        fit = params["team"][stat]
        out[stat] = _team_features(rows, stat, fit["prior_games"], fit["league_average"]) @ np.array(fit["coef"])
    return out


def _row_keys(row: _ProjectionRow) -> dict[str, int]:
    return {k: getattr(row.game, k) for k in ("season", "week", "game_id", "team_id", "opponent_id")}


def _team_frame(rows: Sequence[_ProjectionRow], team: dict[str, np.ndarray], params: dict[str, Any]) -> pl.DataFrame:
    out: list[dict[str, Any]] = []
    for stat, projection in team.items():
        low, high = _range(projection, params["team"][stat]["range"])
        for i, row in enumerate(rows):
            out.append(
                _row_keys(row)
                | {
                    "stat": stat,
                    "season_average": float(np.mean([game.totals[stat] for game in row.history])),
                    "projection": float(projection[i]),
                    "low": int(np.floor(low[i])),
                    "high": int(np.ceil(high[i])),
                }
            )
    return pl.DataFrame(out, schema=_TEAM_SCHEMA).sort("season", "week", "game_id", "team_id", "stat")


def _player_frame(
    rows: Sequence[_ProjectionRow], team: dict[str, np.ndarray], params: dict[str, Any], names: dict[int, str]
) -> pl.DataFrame:
    out: list[dict[str, Any]] = []
    for name, category in _CATEGORIES.items():
        fit = params["player"][name]
        for row, team_yards in zip(rows, team[category.team_yards], strict=True):
            players = _player_history(row, name)
            yards = _split_team_yards(players, team_yards, **fit["split"])
            low, high = _range(yards, fit["range_if_plays"])
            for j in np.flatnonzero(players.projected):
                athlete_id = int(players.athlete_ids[j])
                out.append(
                    _row_keys(row)
                    | {
                        "athlete_id": athlete_id,
                        "athlete_name": names.get(athlete_id),
                        "stat": f"{name}_yards",
                        "games": int(players.has_line[:, j].sum()),
                        "season_average": float(players.yards[:, j].mean()),
                        "projection": float(yards[j]),
                        "low_if_plays": int(np.round(low[j])),
                        "high_if_plays": int(np.round(high[j])),
                    }
                )
    return pl.DataFrame(out, schema=_PLAYER_SCHEMA).sort(
        "season", "week", "game_id", "team_id", "stat", "projection", descending=[False] * 5 + [True]
    )


def _as_polars(frame: pl.DataFrame | pd.DataFrame) -> pl.DataFrame:
    return pl.from_pandas(frame) if isinstance(frame, pd.DataFrame) else frame


def project_cfb_yards(
    season: int,
    week: int | None = None,
    *,
    schedule: pl.DataFrame | None = None,
    player_box: pl.DataFrame | None = None,
    ratings_weekly: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """Project passing, rushing and receiving yards for each team and its main players.

    Covers regular-season games between two FBS teams once both have three games with a full box score.
    A game is projected from earlier games and the ratings through the week before, whether or not it has
    been played, so a past week returns what this method would have said then. A week whose ratings are not
    out yet returns no rows.

    A player is projected when he had a line in one of his team's last two games and has at least 25% of
    its passes, or 10% of its carries or catches, this season. His range holds if he plays: no injury news
    is used, and about one projected player in six ends up without a line. Touchdowns are not projected.

    Args:
        season: Season to project.
        week: Only this week's games; every week of the season when omitted.
        schedule: Use this schedule instead of :func:`load_cfb_schedule`.
        player_box: Use these box scores instead of :func:`load_cfb_player_box`.
        ratings_weekly: Use these ratings instead of :func:`load_cfb_ratings_weekly`.
        return_as_pandas: Return pandas DataFrames instead of polars.

    Returns:
        ``{"teams": ..., "players": ...}``. The projected players of a team add up to less than its
        number; the rest belongs to teammates who are not listed.
        ``teams`` has one row per team, game and stat (``passing_yards``, ``rushing_yards``); ``players`` one row
        per player, game and stat (those two and ``receiving_yards``). Both hold the average before the game, the
        projection and the ends of its 80% range, which for a player assume he plays.

    Example:
        Quick start::

            from sportsdataverse.cfb import project_cfb_yards
            yards = project_cfb_yards(2026, week=10)
            yards["players"].filter(stat="rushing_yards").sort("projection", descending=True).head()

        What a team's listed players leave over::

            import polars as pl
            team = yards["teams"].filter(stat="rushing_yards")
            listed = yards["players"].filter(stat="rushing_yards").group_by("game_id", "team_id")
            team.join(listed.agg(pl.col("projection").sum().alias("listed")), on=["game_id", "team_id"])
    """
    games = _as_polars(load_cfb_schedule(season) if schedule is None else schedule)
    box = _as_polars(load_cfb_player_box(season) if player_box is None else player_box)
    ratings = _as_polars(load_cfb_ratings_weekly(season) if ratings_weekly is None else ratings_weekly)

    rows: list[_ProjectionRow] = []
    if games.height and box.height and ratings.height:
        rows = _projection_rows(_team_games(games.filter(pl.col("season") == season), box, ratings))
        rows = [row for row in rows if week is None or row.game.week == week]
    if not rows:
        teams, players = pl.DataFrame(schema=_TEAM_SCHEMA), pl.DataFrame(schema=_PLAYER_SCHEMA)
    else:
        params = _load_params()
        team = _project_teams(rows, params)
        teams, players = _team_frame(rows, team, params), _player_frame(rows, team, params, _names(box))
    if return_as_pandas:
        return {"teams": teams.to_pandas(), "players": players.to_pandas()}
    return {"teams": teams, "players": players}
