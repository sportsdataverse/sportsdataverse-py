"""Per-stat memory: each box stat filtered over a player's games with its own half-life and padding.

The box prior v2 reads one 365-day window for every stat (:func:`~sportsdataverse.nba.nba_box_prior.box_prior_features`),
so last week's shot attempts and last winter's count the same. Roles change fast and shooting skill slowly, so
here each stat keeps its own memory. Three steps, chained by ``tools/fit_stat_memory.py``:

1. :func:`player_stat_games` -- one row per player-game: each stat's total relative to the league rate through
   that day, and its exposure (on-court possessions, attempts, or games).
2. :func:`stat_state` -- the running state after each game, in one of two forms (:class:`StatMemory`). ``decay``
   multiplies old games by ``0.5 ** (days / half_life)``; ``kalman`` is a scalar random-walk filter whose
   variance grows each day. Both can forget more at a new season and at a team change.
3. :func:`stat_line` -- the filtered league-relative line of every player as of a date, in the columns
   ``box_prior_features(line=...)`` and ``current_impact_prior(line=...)`` take in place of their window rates.

Everything as of a date uses games dated strictly before it. Nothing here is on by default: the published
``nba_current_impact`` still reads the window line. The rating test's settings are :data:`NBA_STAT_MEMORY` with
:data:`NBA_STAT_MEMORY_PARAMS` and a box prior trained on these lines (``tools/gate_stat_memory.py models``).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, overload as _overload

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.nba.nba_current_impact import CurrentImpactParams

_OFF = [f"off_player_{i}" for i in range(1, 6)]
_DEF = [f"def_player_{i}" for i in range(1, 6)]

#: ``{stat: (total column, exposure column)}``. ``off_poss`` / ``def_poss`` are on-court possessions.
STAT_EXPOSURE: dict[str, tuple[str, str]] = {
    "pts": ("pts", "off_poss"),
    "fga": ("fga", "off_poss"),
    "fg3a": ("fg3a", "off_poss"),
    "fta": ("fta", "off_poss"),
    "ast": ("ast", "off_poss"),
    "oreb": ("oreb", "off_poss"),
    "tov": ("tov", "off_poss"),
    "dreb": ("dreb", "def_poss"),
    "stl": ("stl", "def_poss"),
    "blk": ("blk", "def_poss"),
    "pf": ("pf", "def_poss"),
    "fg3_pct": ("fg3m", "fg3a"),
    "mpg": ("min", "gp"),
}
_COUNTS = ["pts", "fg3m", "fg3a", "fga", "fta", "ast", "oreb", "dreb", "stl", "blk", "tov", "pf", "min"]
#: Columns of :func:`stat_line`, in order: what ``box_prior_features(line=...)`` reads.
STAT_LINE_COLUMNS: list[str] = [
    *[f"{s}_rel" for s in ("pts", "fg3m", "fga", "fta", "ast", "oreb", "dreb", "stl", "blk", "tov", "pf")],
    "mpg_rel",
]


@dataclass(frozen=True)
class StatMemory:
    """How one stat is remembered.

    Attributes:
        form: ``"decay"`` or ``"kalman"``.
        pad: Exposure of padding toward the league average. Under ``kalman`` it is the entry prior's weight.
        half_life: Days for a game to lose half its weight (``decay``).
        drift: Variance added per day, in units of one exposure's noise variance (``kalman``).
        season: At a new season: the share of old weight kept (``decay``, 1 = all) or the variance added
            (``kalman``, 0 = none).
        team: The same at a team change.
        cap: The most days that one gap between games counts for.
    """

    form: Literal["decay", "kalman"]
    pad: float
    half_life: float = 365.0
    drift: float = 0.0
    season: float = 1.0
    team: float = 1.0
    cap: float = float("inf")


#: The NBA settings ``tools/fit_stat_memory.py`` chose on 2006-07 to 2012-13 (seasons 2007-2013): each stat in the
#: form that forecast 2011-2013 better after being tuned on 2007-2010. Those check seasons beat a tuned 365-day
#: window for every stat in all three seasons. No season after 2013 was read.
NBA_STAT_MEMORY: dict[str, StatMemory] = {
    "pts": StatMemory("kalman", 202.5, drift=3.832e-06, season=7.809e-07, team=0.0008935),
    "fga": StatMemory("kalman", 120.8, drift=7.536e-06, season=3.676e-08, team=0.002225),
    "fg3a": StatMemory("kalman", 31.79, drift=1.198e-05, season=6.072e-08, team=0.002317),
    "fta": StatMemory("kalman", 368.0, drift=2.482e-06, season=1.794e-07, team=0.0002564),
    "ast": StatMemory("kalman", 45.99, drift=3.241e-06, season=5.846e-07, team=0.001299),
    "oreb": StatMemory("kalman", 97.47, drift=1.446e-06, season=2.769e-06, team=2.526e-07),
    "tov": StatMemory("kalman", 497.1, drift=5.819e-07, season=0.0001362, team=0.0001758),
    "dreb": StatMemory("kalman", 130.6, drift=1.359e-06, season=0.0002002, team=7.587e-05),
    "stl": StatMemory("kalman", 724.8, drift=1.305e-07, season=5.066e-05, team=2.23e-05),
    "blk": StatMemory("kalman", 134.4, drift=1.821e-06, season=3.723e-06, team=1.711e-06),
    "pf": StatMemory("decay", 105.2, half_life=165.6, season=0.9781, team=0.8423),
    "fg3_pct": StatMemory("kalman", 138.2, drift=5.502e-07, season=8.618e-05, team=1.938e-07),
    "mpg": StatMemory("kalman", 0.8781, drift=0.002268, season=3.022e-06, team=0.2888),
}

#: The rating filter's shock and drift SDs when its prior is built on :data:`NBA_STAT_MEMORY` lines, fitted on
#: 2006-07 to 2012-13 as ``tools/fit_current_impact.py`` fits the published ones (28-day forward error; Nelder-Mead
#: stopped at its 80-evaluation cap). With these the per-stat rating beat the published ``nba_current_impact`` on
#: 2014-2026, scored once (``tools/gate_stat_memory.py``). It is not published.
NBA_STAT_MEMORY_PARAMS: CurrentImpactParams = CurrentImpactParams(
    entry_sd=0.9465403086081231,
    season_sd=0.3565476895829341,
    team_sd=0.05155682556073294,
    drift_sd=0.023290438763853605,
)


def player_stat_games(
    player_logs: pl.DataFrame, possessions: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """One row per player-game: league-relative stat totals and exposures, sorted by player and date.

    The league rate a game is centered on is the season's rate through that day, so a row never changes when
    later games are added. A player-game with no full-lineup possession is dropped.

    Args:
        player_logs: ``leaguegamelog`` ``P`` rows (``game_id``, ``game_date``, ``player_id``, ``team_id`` and the
            box counts), any number of seasons.
        possessions: Possession+lineup rows of the same games, with ``game_id`` and ``season``.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        ``player_id`` (Int64), ``game_id`` (Utf8), ``game_date`` (Date), ``season`` / ``team_id`` (Int64) and, per
        stat of :data:`STAT_EXPOSURE`, ``{stat}_x`` (total minus league rate times exposure), ``{stat}_n``
        (exposure) and ``{stat}_lg`` (the league rate), Float64.

    Raises:
        ValueError: If the logs and possessions share no game.

    Example:
        Two seasons of games::

            from sportsdataverse.nba.nba_stat_memory import player_stat_games
            games = player_stat_games(logs["player"], possessions)
    """
    logs = player_logs.rename(
        {a: b for a, b in (("fg3_m", "fg3m"), ("fg3_a", "fg3a")) if a in player_logs.columns and b not in player_logs.columns}
    )  # fmt: skip
    logs = logs.select(
        pl.col("player_id").cast(pl.Int64),
        pl.col("game_id").cast(pl.Utf8),
        pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
        pl.col("team_id").cast(pl.Int64),
        *[pl.col(c).cast(pl.Float64).fill_null(0.0) for c in _COUNTS],
    )
    full = possessions.drop_nulls([*_OFF, *_DEF]).with_columns(pl.col("game_id").cast(pl.Utf8))

    def on_court(cols: list[str], name: str) -> pl.DataFrame:
        long = full.select("game_id", "season", *cols).unpivot(
            on=cols, index=["game_id", "season"], variable_name="_slot", value_name="player_id"
        )
        return long.group_by("game_id", "season", pl.col("player_id").cast(pl.Int64)).agg(
            pl.len().cast(pl.Float64).alias(name)
        )

    keys = ["game_id", "season", "player_id"]
    court = on_court(_OFF, "off_poss").join(on_court(_DEF, "def_poss"), on=keys, how="full", coalesce=True)
    g = logs.join(court, on=["game_id", "player_id"], how="inner").with_columns(
        pl.col("season").cast(pl.Int64), pl.col("off_poss", "def_poss").fill_null(0.0), pl.lit(1.0).alias("gp")
    )
    if g.height == 0:
        raise ValueError("no player-game of the logs matches a possession: check the game_id formats")
    pairs = {s: (pl.col(x), pl.col(n)) for s, (x, n) in STAT_EXPOSURE.items()}
    daily = g.group_by("season", "game_date").agg(
        *[x.sum().alias(f"{s}_dx") for s, (x, _) in pairs.items()],
        *[n.sum().alias(f"{s}_dn") for s, (_, n) in pairs.items()],
    )
    daily = daily.sort("season", "game_date").select(
        "season",
        "game_date",
        *[
            (pl.col(f"{s}_dx").cum_sum().over("season") / pl.col(f"{s}_dn").cum_sum().over("season")).alias(f"{s}_lg")
            for s in pairs
        ],
    )
    out = (
        g.join(daily, on=["season", "game_date"], how="left")
        .select(
            "player_id",
            "game_id",
            "game_date",
            "season",
            "team_id",
            *[(x - pl.col(f"{s}_lg") * n).alias(f"{s}_x") for s, (x, n) in pairs.items()],
            *[n.alias(f"{s}_n") for s, (_, n) in pairs.items()],
            *[f"{s}_lg" for s in pairs],
        )
        .sort("player_id", "game_date", "game_id")
    )
    return out.to_pandas() if return_as_pandas else out


class GameSequence:
    """The game order of :func:`player_stat_games` rows, computed once and reused for every stat.

    Args:
        games: :func:`player_stat_games` output (sorted by player, then date).
    """

    def __init__(self, games: pl.DataFrame) -> None:
        self.pid = games["player_id"].to_numpy()
        self.day = games["game_date"].cast(pl.Int32).to_numpy().astype(np.int64)
        self.season = games["season"].to_numpy()
        team = games["team_id"].to_numpy()
        same = np.r_[False, self.pid[1:] == self.pid[:-1]] if self.pid.size else np.zeros(0, dtype=bool)
        if np.any(same[1:] & (np.diff(self.day) < 0)):
            raise ValueError("games must be sorted by player_id and game_date")
        prev = np.maximum(np.arange(self.pid.size) - 1, 0)
        self.gap = np.where(same, self.day - self.day[prev], 0).astype(np.float64)
        self.new_season = same & (self.season != self.season[prev])
        self.new_team = same & (team != team[prev])
        first = np.maximum.accumulate(np.where(same, 0, np.arange(self.pid.size))) if self.pid.size else prev
        k = np.arange(self.pid.size) - first
        order = np.argsort(k, kind="stable")
        self.steps: list[np.ndarray] = np.split(order, np.flatnonzero(np.diff(k[order])) + 1) if k.size else []

    def last_before(self, day: dt.date) -> np.ndarray:
        """Row index of each player's last game dated strictly before ``day`` (players with none are absent)."""
        d = (day - dt.date(1970, 1, 1)).days
        rows = np.flatnonzero(self.day < d)
        if not rows.size:
            return rows
        return rows[np.r_[self.pid[rows][1:] != self.pid[rows][:-1], True]]


def stat_state(seq: GameSequence, x: np.ndarray, n: np.ndarray, memory: StatMemory) -> tuple[np.ndarray, np.ndarray]:
    """The filter's weighted total and weight after every game.

    Args:
        seq: The games' order.
        x: League-relative totals (``{stat}_x``).
        n: Exposures (``{stat}_n``).
        memory: The stat's :class:`StatMemory`.

    Returns:
        ``(sx, sn)``, aligned with the games. Under ``kalman`` they already hold the entry prior.
    """
    sx, sn = np.array(x, dtype=np.float64), np.array(n, dtype=np.float64)
    gap = np.minimum(seq.gap, memory.cap)
    if memory.form == "decay":
        keep = 0.5 ** (gap / memory.half_life)
        keep = keep * np.where(seq.new_season, memory.season, 1.0) * np.where(seq.new_team, memory.team, 1.0)
        for rows in seq.steps[1:]:
            sx[rows] += keep[rows] * sx[rows - 1]
            sn[rows] += keep[rows] * sn[rows - 1]
        return sx, sn
    add = memory.drift * gap + memory.season * seq.new_season + memory.team * seq.new_team
    if seq.steps:
        sn[seq.steps[0]] += memory.pad  # mean 0 at entry: league average
    for rows in seq.steps[1:]:
        old = sn[rows - 1]
        w = old / (1.0 + old * add[rows])  # the precision after the random walk's extra variance
        sx[rows] += w * sx[rows - 1] / old
        sn[rows] += w
    return sx, sn


_RateVector = np.ndarray[tuple[int], np.dtype[np.float64]]


@_overload
def stat_rate(
    seq: GameSequence, state: tuple[np.ndarray, np.ndarray], rows: int, day: int, season: int, memory: StatMemory,
) -> np.float64: ...  # fmt: skip


@_overload
def stat_rate(
    seq: GameSequence, state: tuple[np.ndarray, np.ndarray], rows: np.ndarray, day: np.ndarray | int,
    season: np.ndarray | int, memory: StatMemory,
) -> _RateVector: ...  # fmt: skip


def stat_rate(
    seq: GameSequence, state: tuple[np.ndarray, np.ndarray], rows: np.ndarray | int, day: np.ndarray | int,
    season: np.ndarray | int, memory: StatMemory,
) -> _RateVector | np.float64:  # fmt: skip
    """The league-relative rate at ``day`` from the states of ``rows`` (each player's last game before it).

    Args:
        seq: The games' order.
        state: :func:`stat_state` output.
        rows: Game rows, or a single index with a scalar day and season.
        day: Days since 1970-01-01, one or per row.
        season: The season (end year) of ``day``, one or per row.
        memory: The stat's :class:`StatMemory`.

    Returns:
        A Float64 vector in row order, or a scalar for a single integer index.
        Zero is league average. The Kalman state already includes the entry
        prior. Decay adds the pad only after discounting the observations.
    """
    sx, sn = state[0][rows], state[1][rows]
    rates: _RateVector | np.float64
    if memory.form == "kalman":  # a random walk's mean does not move between games
        rates = sx / sn
    else:
        keep = 0.5 ** (np.minimum(day - seq.day[rows], memory.cap) / memory.half_life)
        keep = keep * np.where(season > seq.season[rows], memory.season, 1.0)
        rates = sx * keep / (sn * keep + memory.pad)
    return rates


def stat_line(
    games: pl.DataFrame,
    memories: Mapping[str, StatMemory],
    as_of: dt.date,
    season: int,
    *,
    seq: GameSequence | None = None,
    states: Mapping[str, tuple[np.ndarray, np.ndarray]] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Every player's filtered, league-relative box line as of a date.

    Args:
        games: :func:`player_stat_games` output.
        memories: One :class:`StatMemory` per stat of :data:`STAT_EXPOSURE`.
        as_of: The date; only games before it count.
        season: The season (end year) the date belongs to.
        seq: The games' :class:`GameSequence`, to reuse across dates.
        states: ``{stat: stat_state(...)}``, to reuse across dates.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        ``player_id`` (Int64) and :data:`STAT_LINE_COLUMNS` (Float64): rates per 100 possessions relative to the
        league, ``fg3m_rel`` from the filtered attempts and percentage, ``mpg_rel`` in minutes.

    Raises:
        ValueError: If a stat has no memory.

    Example:
        A line for the box prior::

            from sportsdataverse.nba.nba_box_prior import box_prior_features
            from sportsdataverse.nba.nba_stat_memory import NBA_STAT_MEMORY, stat_line
            line = stat_line(games, NBA_STAT_MEMORY, dt.date(2013, 1, 15), 2013)
            feats = box_prior_features(logs_p, logs_t, possessions, bio, line=line)
    """
    if missing := sorted(set(STAT_EXPOSURE) - set(memories)):
        raise ValueError(f"no memory for {missing}")
    seq = seq or GameSequence(games)
    rows = seq.last_before(as_of)
    day = (as_of - dt.date(1970, 1, 1)).days
    rate: dict[str, np.ndarray] = {}
    for s in STAT_EXPOSURE:
        st = (
            states[s]
            if states
            else stat_state(seq, games[f"{s}_x"].to_numpy(), games[f"{s}_n"].to_numpy(), memories[s])
        )
        rate[s] = stat_rate(seq, st, rows, day, season, memories[s])
    frame = _line_frame(games, seq, rows, rate)
    return frame.to_pandas() if return_as_pandas else frame


def _line_frame(
    games: pl.DataFrame, seq: GameSequence, rows: np.ndarray, rate: Mapping[str, np.ndarray]
) -> pl.DataFrame:
    """The :func:`stat_line` frame of ``rows`` (each player's last game) from one league-relative rate per stat."""
    out: dict[str, np.ndarray | pl.Series] = {"player_id": pl.Series(seq.pid[rows], dtype=pl.Int64)}
    if rows.size:  # the newest day's league rates, to turn attempts and percentage into makes
        newest = int(rows[np.argmax(seq.day[rows])])
        lg_a, lg_p = float(games["fg3a_lg"][newest]), float(games["fg3_pct_lg"][newest])
    else:
        lg_a = lg_p = 0.0
    fg3m = (lg_a + rate["fg3a"]) * (lg_p + rate["fg3_pct"]) - lg_a * lg_p
    for c in STAT_LINE_COLUMNS:
        s = c.removesuffix("_rel")
        out[c] = rate["mpg"] if s == "mpg" else 100.0 * (fg3m if s == "fg3m" else rate[s])
    return pl.DataFrame(out)
