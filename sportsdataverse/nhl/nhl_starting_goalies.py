"""Who starts in goal: the chance of each of a team's goalies, from what is known the day before.

The candidates are the goalies the team dressed in its last 25 games of the season (plus, in its first five, the ones
who started for it last season), less any who has since dressed for another team. A gradient-boosted choice model
weighs them against each other, so a team's chances add up to one. What it reads is who started, who dressed, how the
last start went, rest, and the schedule on both sides of the game.
``tools/models/nhl_prediction/fit_starting_goalies.py`` fits it.

Nothing about the game itself is read: not its lineup, and not a team's announcement. A confirmed starter beats this
forecast. The separate nhl_projected_starters selector can use a pregame report for a saves projection.
"""

from __future__ import annotations

import datetime as _dt
from collections import defaultdict
from collections.abc import Callable
from functools import lru_cache
from importlib.resources import files
from typing import Any, Literal, TypedDict, overload

import numpy as np
import pandas as pd
import polars as pl
from numpy.typing import NDArray as _NDArray

from sportsdataverse._temporal import as_date
from sportsdataverse.espn_snapshots import pregame_state_as_of as _pregame_state_as_of
from sportsdataverse.nhl.nhl_loaders import load_nhl_goalie_boxscores, load_nhl_schedule

#: Seasons before the one asked for that feed a goalie's save percentage and his starts of the last two seasons.
HISTORY_SEASONS = 3

#: The goalie boxscores start the season before, and a season needs one before it to read.
FIRST_SEASON = 2011

#: Inputs in the booster's order.
FEATURE_NAMES = (
    "last",
    "last2",
    "s3",
    "s10",
    "season_share",
    "recent_share",
    "prev_share",
    "prev2_share",
    "streak",
    "rest",
    "dressed_last",
    "dressed_share5",
    "dressed_games",
    "relief_last",
    "pulled",
    "last_save_pct",
    "last_win",
    "last_goals_against",
    "starts7",
    "starts14",
    "save_pct",
    "shots_seen",
    "played_yesterday",
    "plays_tomorrow",
    "played_two_days_ago",
    "plays_in_two_days",
    "team_rest",
    "opp_win_pct",
    "team_win_pct",
    "playoffs",
    "home",
    "team_games",
)

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "season": pl.Int64,
    "game_id": pl.Int64,
    "game_date": pl.Date,
    "team": pl.Utf8,
    "opp_team": pl.Utf8,
    "is_home": pl.Boolean,
    "player_id": pl.Int64,
    "player_name": pl.Utf8,
    "start_prob": pl.Float64,
    "started": pl.Boolean,
}

_POOL_GAMES = 25
_EARLY_GAMES = 5
_MIN_PRIOR_STARTS = 3
_REST_CAP = 30
_SAVE_PCT_PRIOR = 0.905
_SAVE_PCT_KAPPA = 600.0
_GAME_DECAY = 0.985  # of a goalie's earlier shots, per game he played
_SHARE_DECAY = 0.88  # of a team's earlier starts, per game
_SHARE_WEIGHTS = tuple(_SHARE_DECAY**i for i in range(40))  # newest start first
_ONE_DAY = _dt.timedelta(days=1)


class _Goalie(TypedDict):
    player_id: int
    starter: bool
    seconds: int
    shots: float
    goals: float
    win: bool


class _Played(TypedDict):
    date: _dt.date
    starter: int
    seconds: dict[int, int]
    pulled: bool
    save_pct: float
    goals: float
    win: bool


def _games(box: pl.DataFrame) -> pl.DataFrame:
    """Regular-season and playoff goalie rows, typed, in playing order; ``season`` is the year the season ends."""
    game_id = pl.col("game_id").cast(pl.Int64)
    minutes = pl.col("toi").str.split_exact(":", 1)
    return (
        box.select(
            game_id,
            ((game_id // 1_000_000) + 1).alias("season"),
            ((game_id // 10_000) % 100).alias("kind"),
            as_date(pl.col("game_date")).alias("date"),
            pl.col("team_abbrev").alias("team"),
            (pl.col("home_away") == "home").alias("is_home"),
            pl.col("player_id").cast(pl.Int64),
            pl.col("player_name").cast(pl.Utf8),
            pl.col("starter").fill_null(False),
            (
                minutes.struct.field("field_0").cast(pl.Int64, strict=False) * 60
                + minutes.struct.field("field_1").cast(pl.Int64, strict=False)
            )
            .fill_null(0)
            .alias("seconds"),
            pl.col("shots_against").cast(pl.Float64).fill_null(0.0).alias("shots"),
            pl.col("goals_against").cast(pl.Float64).fill_null(0.0).alias("goals"),
            (pl.col("decision") == "W").fill_null(False).alias("win"),
        )
        .filter(pl.col("kind").is_in([2, 3]))
        .sort("date", "game_id", "team", "player_id")
    )


def _calendar(schedule: pl.DataFrame) -> pl.DataFrame:
    """One row per team and scheduled regular-season or playoff game."""
    game_id = pl.col("game_id").cast(pl.Int64)
    games = schedule.select(
        game_id,
        ((game_id // 10_000) % 100).alias("kind"),
        as_date(pl.col("game_date")).alias("date"),
        "home_team_abbr",
        "away_team_abbr",
    ).filter(pl.col("kind").is_in([2, 3]))
    sides = [
        games.select(
            "game_id",
            "kind",
            "date",
            pl.col(f"{us}_team_abbr").alias("team"),
            pl.col(f"{them}_team_abbr").alias("opp_team"),
            pl.lit(us == "home").alias("is_home"),
        )
        for us, them in (("home", "away"), ("away", "home"))
    ]
    return pl.concat(sides).drop_nulls().sort("date", "game_id", "team")


def _next_games(calendar: pl.DataFrame, played: pl.DataFrame) -> pl.DataFrame:
    """Each team's next game: its first on the calendar after its last one in the boxscores."""
    last = played.group_by("team").agg(pl.col("date").max().alias("_last"))
    return (
        calendar.join(played.select("game_id").unique(), on="game_id", how="anti")
        .join(last, on="team", how="left")
        .filter(pl.col("_last").is_null() | (pl.col("date") > pl.col("_last")))
        .sort("date", "game_id")
        .unique("team", keep="first", maintain_order=True)
        .drop("_last")
    )


def _share(starters: list[int], player_id: int) -> float:
    return sum(s == player_id for s in starters) / len(starters) if starters else 0.0


def _recent_share(starters: list[int], player_id: int) -> float:
    """Weight the last 40 starts from most to least recent, using only games played."""
    if not starters:
        return 0.0
    window = starters[-len(_SHARE_WEIGHTS) :]
    weights = _SHARE_WEIGHTS[: len(window)]
    own = sum(weight for weight, starter in zip(weights, reversed(window), strict=True) if starter == player_id)
    return own / sum(weights)


class _Record:
    """What is known of every goalie and team on the morning of a day."""

    def __init__(self) -> None:
        self.shots: defaultdict[int, float] = defaultdict(float)  # each goalie's, earlier ones counting for less
        self.goals: defaultdict[int, float] = defaultdict(float)
        self.team_of: dict[int, str] = {}  # the last team each goalie dressed for
        self.history: defaultdict[str, list[_Played]] = defaultdict(list)  # the season's games, per team

    def dressed(self, player_id: int, team: str, shots: float, goals: float) -> None:
        self.team_of[player_id] = team
        if shots:
            self.shots[player_id] = self.shots[player_id] * _GAME_DECAY + shots
            self.goals[player_id] = self.goals[player_id] * _GAME_DECAY + goals

    def played(self, team: str, date: _dt.date, goalies: list[_Goalie]) -> None:
        """Add a finished game."""
        first = next((x for x in goalies if x["starter"]), None)
        if first is None:
            return
        self.history[team].append(
            {
                "date": date,
                "starter": first["player_id"],
                "seconds": {x["player_id"]: x["seconds"] for x in goalies},
                "pulled": first["seconds"] < 0.8 * sum(x["seconds"] for x in goalies),
                "save_pct": (first["shots"] - first["goals"] + 30 * _SAVE_PCT_PRIOR) / (first["shots"] + 30),
                "goals": first["goals"],
                "win": any(x["win"] for x in goalies),
            }
        )
        for x in goalies:
            self.dressed(x["player_id"], team, x["shots"], x["goals"])

    def candidates(self, team: str, regulars: list[int]) -> list[int]:
        """The goalies who could start ``team``'s next game; ``regulars`` started somewhere last season."""
        h = self.history[team]
        pool = list(dict.fromkeys(p for q in reversed(h[-_POOL_GAMES:]) for p in q["seconds"]))
        if len(h) < _EARLY_GAMES:
            pool += [p for p in regulars if p not in pool]
        return [p for p in pool if self.team_of[p] == team]

    def win_pct(self, team: str) -> float:
        """Share of the last 20 games won, with ten even games added."""
        wins = [q["win"] for q in self.history[team][-20:]]
        return (sum(wins) + 5) / (len(wins) + 10)

    def goalie_inputs(self, p: int, team: str, date: _dt.date) -> dict[str, float]:
        """The inputs that differ between a team's goalies, but for the past seasons' starts."""
        h = self.history[team]
        order = [q["starter"] for q in h]
        own = [q for q in h if q["starter"] == p]
        since = [(date - q["date"]).days for q in own]
        relieved = bool(h) and order[-1] != p and h[-1]["seconds"].get(p, 0) > 0
        shots, goals = self.shots[p], self.goals[p]
        return {
            "last": order[-1:] == [p],
            "last2": order[-2:-1] == [p],
            "s3": _share(order[-3:], p),
            "s10": _share(order[-10:], p),
            "season_share": _share(order, p),
            "recent_share": _recent_share(order, p),
            "streak": min(next((i for i, s in enumerate(reversed(order)) if s != p), len(order)), 10),
            "rest": min([_REST_CAP, *since[-1:]]),
            "dressed_last": any(p in q["seconds"] for q in h[-1:]),
            "dressed_share5": sum(p in q["seconds"] for q in h[-5:]) / max(len(h[-5:]), 1),
            "dressed_games": sum(p in q["seconds"] for q in h),
            "relief_last": relieved,
            **_last_start(own),
            "starts7": sum(s <= 7 for s in since),
            "starts14": sum(s <= 14 for s in since),
            "save_pct": (shots - goals + _SAVE_PCT_KAPPA * _SAVE_PCT_PRIOR) / (shots + _SAVE_PCT_KAPPA),
            "shots_seen": shots,
        }


def _last_start(own: list[_Played]) -> dict[str, float]:
    if not own:
        return {"pulled": False, "last_save_pct": _SAVE_PCT_PRIOR, "last_win": 0.5, "last_goals_against": 3.0}
    q = own[-1]
    return {
        "pulled": q["pulled"],
        "last_save_pct": q["save_pct"],
        "last_win": q["win"],
        "last_goals_against": q["goals"],
    }


def _past_starts(before: pl.DataFrame) -> dict[tuple[int, int], tuple[int, float]]:
    """Per past season and goalie: his starts, and those over the games a team played in it."""
    starts = before.filter(pl.col("starter")).group_by("season", "player_id").len("n")
    team_games = before.group_by("season").agg(
        pl.struct("game_id", "team").n_unique().alias("g"), pl.col("team").n_unique().alias("t")
    )
    return {(yr, p): (n, n * t / g) for yr, p, n, g, t in starts.join(team_games, on="season").iter_rows()}


def _by_side(now: pl.DataFrame) -> dict[tuple[int, str], list[_Goalie]]:
    """The goalies each team dressed, per game."""
    sides: defaultdict[tuple[int, str], list[_Goalie]] = defaultdict(list)
    for r in now.iter_rows(named=True):
        sides[r["game_id"], r["team"]].append(
            {
                "player_id": r["player_id"],
                "starter": r["starter"],
                "seconds": r["seconds"],
                "shots": r["shots"],
                "goals": r["goals"],
                "win": r["win"],
            }
        )
    return sides


def starter_inputs(box: pl.DataFrame, schedule: pl.DataFrame, season: int, *, upcoming: bool = True) -> pl.DataFrame:
    """The model's inputs, one row per candidate goalie of every team-game of ``season``.

    Args:
        box: goalie boxscores of ``season`` and the :data:`HISTORY_SEASONS` before it.
        schedule: ``season``'s schedule.
        season: the year the season ends.
        upcoming: add each team's next game that has no boxscore yet.

    Returns:
        polars.DataFrame: the columns of the public output but ``start_prob``, then :data:`FEATURE_NAMES` (Float64).
    """
    rows = _games(box).filter(pl.col("season").is_between(season - HISTORY_SEASONS, season))
    calendar = _calendar(schedule)
    now = rows.filter(pl.col("season") == season)
    before = rows.filter(pl.col("season") < season)

    names: dict[int, str] = dict(rows.select("player_id", "player_name").iter_rows())
    known = _Record()
    for row in before.select("player_id", "team", "shots", "goals").iter_rows():
        known.dressed(*row)
    past = _past_starts(before)
    regulars = [p for p in known.team_of if past.get((season - 1, p), (0, 0.0))[0] >= _MIN_PRIOR_STARTS]
    days = set(calendar.select("team", "date").iter_rows())
    sides = _by_side(now)
    slate = calendar.join(now.select("game_id").unique(), on="game_id", how="semi")
    if upcoming:
        slate = pl.concat([slate, _next_games(calendar, now)])
    slate = slate.sort("date", "game_id", "team")

    out: list[dict[str, Any]] = []
    for _, day in slate.group_by("date", maintain_order=True):
        sides_today = day.rows(named=True)
        for g in sides_today:
            team, date, h = g["team"], g["date"], known.history[g["team"]]
            started = next((x["player_id"] for x in sides.get((g["game_id"], team), []) if x["starter"]), None)
            shared = {
                "played_yesterday": (team, date - _ONE_DAY) in days,
                "plays_tomorrow": (team, date + _ONE_DAY) in days,
                "played_two_days_ago": (team, date - 2 * _ONE_DAY) in days,
                "plays_in_two_days": (team, date + 2 * _ONE_DAY) in days,
                "team_rest": min([10, *((date - q["date"]).days for q in h[-1:])]),
                "opp_win_pct": known.win_pct(g["opp_team"]),
                "team_win_pct": known.win_pct(team),
                "playoffs": g["kind"] == 3,
                "home": g["is_home"],
                "team_games": len(h),
            }
            for p in known.candidates(team, regulars):
                values = shared | known.goalie_inputs(p, team, date)
                values |= {
                    name: past.get((season - back, p), (0, 0.0))[1]
                    for name, back in (("prev_share", 1), ("prev2_share", 2))
                }
                out.append(
                    {
                        "season": season,
                        "game_id": g["game_id"],
                        "game_date": date,
                        "team": team,
                        "opp_team": g["opp_team"],
                        "is_home": g["is_home"],
                        "player_id": p,
                        "player_name": names.get(p),
                        "started": None if started is None else p == started,
                        **{k: float(values[k]) for k in FEATURE_NAMES},
                    }
                )
        for g in sides_today:  # only once the whole day is read
            known.played(g["team"], g["date"], sides.get((g["game_id"], g["team"]), []))
    schema = {k: v for k, v in _SCHEMA.items() if k != "start_prob"} | dict.fromkeys(FEATURE_NAMES, pl.Float64)
    return pl.DataFrame(out, schema=schema, orient="row")


def choice_probabilities(margin: np.ndarray, group: np.ndarray) -> _NDArray[np.float64]:
    """Softmax of ``margin`` within each ``group`` (integer codes from 0)."""
    top = np.full(group.max() + 1, -np.inf)
    np.maximum.at(top, group, margin)
    e = np.exp(margin - top[group])
    probabilities: _NDArray[np.float64] = e / np.bincount(group, e)[group]
    return probabilities


def team_game_codes(inputs: pl.DataFrame) -> _NDArray[np.int64]:
    """An integer code per team-game, for :func:`choice_probabilities`."""
    code = pl.struct("game_id", "team").rank("dense").cast(pl.Int64) - 1
    codes: _NDArray[np.int64] = inputs.select(code).to_series().to_numpy()
    return codes


@lru_cache(maxsize=1)
def _booster() -> Any:
    import xgboost as xgb

    raw = files("sportsdataverse.nhl").joinpath("models", "nhl_starting_goalie.ubj").read_bytes()
    booster = xgb.Booster()
    booster.load_model(bytearray(raw))
    if tuple(booster.feature_names or ()) != FEATURE_NAMES:
        raise ValueError(f"nhl_starting_goalie.ubj was fitted on other inputs: {booster.feature_names}")
    return booster


@overload
def nhl_starting_goalies(
    season: int,
    *,
    load_goalie_boxscores: Callable[[Any], pl.DataFrame] | None = ...,
    load_schedule: Callable[[Any], pl.DataFrame] | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_starting_goalies(
    season: int,
    *,
    load_goalie_boxscores: Callable[[Any], pl.DataFrame] | None = ...,
    load_schedule: Callable[[Any], pl.DataFrame] | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_starting_goalies(
    season: int,
    *,
    load_goalie_boxscores: Callable[[Any], pl.DataFrame] | None = None,
    load_schedule: Callable[[Any], pl.DataFrame] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Chance that each of a team's goalies starts, for every game played this season and each team's next one.

    Every row uses only games before its own, and nothing announced about it. On 2024-25 to December 2026, seasons the
    tested model was not fitted on, the likeliest goalie started 77% of the time, against 59% for the goalie with the
    most starts in the team's last ten games. A starter the team has confirmed is a better guide than this.

    Args:
        season: the year the season ends (2027 is 2026-27), 2011 or later.
        load_goalie_boxscores: the goalie-box loader, called as ``f(seasons)`` with ``season`` and up to three seasons
            before it; ``None`` reads :func:`~sportsdataverse.nhl.nhl_loaders.load_nhl_goalie_boxscores`.
        load_schedule: the schedule loader, called as ``f([season])``; ``None`` reads
            :func:`~sportsdataverse.nhl.nhl_loaders.load_nhl_schedule`.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        A polars (or pandas) DataFrame, one row per team-game and candidate goalie, likeliest first. The candidates are
        the goalies the team dressed in its last 25 games and, in its first five games, those who started for it last
        season, but for any who has since dressed for another team, so a goalie new to the team has no row before he
        first dresses. A team's chances add up to 1. ``started`` is null for a game not played yet. No data returns a
        zero-row frame with this schema.

        |col_name    |type    |
        |:-----------|:-------|
        |season      |Int64   |
        |game_id     |Int64   |
        |game_date   |Date    |
        |team        |String  |
        |opp_team    |String  |
        |is_home     |Boolean |
        |player_id   |Int64   |
        |player_name |String  |
        |start_prob  |Float64 |
        |started     |Boolean |

    Raises:
        ValueError: if ``season`` is before 2011, the first season with one before it to read.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import nhl_starting_goalies
            goalies = nhl_starting_goalies(2027)
            goalies.filter(pl.col("started").is_null())  # each team's next game

        The likeliest starters of the games to come, both teams of each, as ``nhl_goalie_saves(starters=...)`` takes
        them::

            starters = goalies.filter(pl.col("started").is_null()).unique(["game_id", "team"], keep="first")
            starters = starters.filter(pl.len().over("game_id") == 2)
    """
    if season < FIRST_SEASON:
        raise ValueError(f"season must be {FIRST_SEASON} or later, got {season}")
    seasons = [y for y in range(season - HISTORY_SEASONS, season + 1) if y >= FIRST_SEASON - 1]
    box = (load_goalie_boxscores or load_nhl_goalie_boxscores)(seasons)
    schedule = (load_schedule or load_nhl_schedule)([season])
    empty = box.is_empty() or schedule.is_empty()
    inputs = pl.DataFrame() if empty else starter_inputs(box, schedule, season)
    if inputs.is_empty():  # xgboost warns about an empty matrix
        out = pl.DataFrame(schema=_SCHEMA)
    else:
        import xgboost as xgb

        matrix = xgb.DMatrix(inputs.select(FEATURE_NAMES).to_numpy(), feature_names=list(FEATURE_NAMES))
        margin = _booster().predict(matrix, output_margin=True).astype(np.float64)
        chance = choice_probabilities(margin, team_game_codes(inputs))
        out = (
            inputs.with_columns(pl.Series("start_prob", chance))
            .select(list(_SCHEMA))
            .sort("game_date", "game_id", "is_home", "start_prob", "player_id", descending=[False] * 3 + [True, False])
        )
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def nhl_projected_starters(
    goalies: pl.DataFrame,
    snapshots: pl.DataFrame,
    *,
    as_of: _dt.datetime | pl.Expr,
    include_expected: bool = False,
) -> pl.DataFrame:
    """Select both starters for a saves projection using goalie reports available before puck drop.

    A single active Confirmed report takes precedence over the model's first choice when its NHL player id
    matches a candidate for that team and game. Otherwise the highest model probability wins, with the
    lower player id breaking a tie. Selection leaves each goalie's model probability unchanged.

    Args:
        goalies: nhl_starting_goalies rows for the games to project. Supply only forecasts available
            at the decision time. The observed started column is ignored.
        snapshots: load_nhl_pregame_snapshots rows, available from November 25, 2026.
        as_of: a timezone-aware decision time or an expression on the snapshots, such as an hour
            before each game. A cutoff at or after puck drop ignores reports for that game.
        include_expected: also use a single Expected report. By default only Confirmed qualifies.

    Returns:
        A polars DataFrame with the selected candidate's fields except started, plus starter_source
        (model, Confirmed or Expected). Only complete pairs are returned, ready for nhl_goalie_saves.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import (
                load_nhl_pregame_snapshots, nhl_goalie_saves, nhl_projected_starters, nhl_starting_goalies,
            )
            slate = nhl_starting_goalies(2027).filter(pl.col("game_date") == pl.date(2026, 11, 25))
            starters = nhl_projected_starters(
                slate, load_nhl_pregame_snapshots(2027),
                as_of=pl.col("start_time_utc") - pl.duration(hours=1),
            )
            saves = nhl_goalie_saves(2027, starters=starters)
    """
    side = ["game_id", "team"]
    cutoff = pl.lit(as_of) if isinstance(as_of, _dt.datetime) else as_of
    statuses = ["Confirmed", "Expected"] if include_expected else ["Confirmed"]
    # Check the whole active goalie slot before narrowing by status or player. Two
    # conflicting reports must not turn into one just because one id failed to bridge.
    active = _pregame_state_as_of(snapshots, as_of).filter(
        pl.col("kind") == "probable_goalie",
        pl.col("source") == "espn_scoreboard",
        cutoff.dt.convert_time_zone("UTC") < pl.col("start_time_utc"),
    )
    reports = active.filter(
        pl.len().over("game_id", "team_abbr") == 1,
        pl.col("status").is_in(statuses),
        pl.col("player_id").is_not_null(),
    ).select(
        "game_id",
        as_date(pl.col("game_date")).alias("game_date"),
        pl.col("team_abbr").alias("team"),
        "player_id",
        pl.col("status").alias("starter_source"),
    )
    # A null player or side is not a second distinct starter in a two-team game.
    candidates = goalies.select([key for key in _SCHEMA if key != "started"]).drop_nulls(
        [*side, "game_date", "is_home", "player_id"]
    )
    ranked = (
        candidates.join(reports, on=[*side, "game_date", "player_id"], how="left", validate="m:1")
        .sort(["starter_source", "start_prob", "player_id"], descending=[False, True, False], nulls_last=True)
        .unique(side, keep="first")
    )
    return (
        ranked.filter(
            pl.len().over("game_id") == 2,
            pl.col("is_home").n_unique().over("game_id") == 2,
            pl.col("player_id").n_unique().over("game_id") == 2,
        )
        .with_columns(pl.col("starter_source").fill_null("model"))
        .sort("game_date", "game_id", "is_home")
    )
