"""Per-stat forecasts that also read how fast a stat is changing, how long a player was away, and who coaches him.

:class:`PaceInputs` is :class:`~sportsdataverse.nba.nba_stat_role.RoleInputs` with memories in which a long absence
counts for a limited number of days, and with five more columns. :func:`league_on_day` measures every game against the
league of the weeks before it, not only against its season so far.

Off by default and read by no published file. What they did for next season's games is in
``tools/models/joint_impact/every_step.py``.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_stat_combine import FIRST_SEASON
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, StatMemory, stat_rate, stat_state
from sportsdataverse.nba.nba_stat_role import RoleInputs

#: Half-lives of a stat's fast and slow averages, as multiples of its own. A priori.
PACE_SPANS: tuple[float, float] = (0.25, 3.0)

#: Days of games, the day itself included, that say where the league stands, and average days mixed in. A priori.
LEAGUE_DAYS: int = 30
LEAGUE_PAD_DAYS: int = 10

#: Each stat's memory when one gap between games counts for a limited number of days, from
#: ``tools/models/joint_impact/stat_caps.py``: fitted on the next games of 2000 to 2007 and better than the same memory
#: without the limit on 2008 to 2013 too, for every stat but ``fg3_pct`` (fading) and ``tov`` and ``fg3_pct`` (Kalman).
NBA_PACE_DECAY: dict[str, StatMemory] = {
    "pts": StatMemory("decay", 61.51, half_life=57.17, season=0.986, team=0.6071, cap=67.0),
    "fga": StatMemory("decay", 38.26, half_life=33.66, season=0.9994, team=0.4513, cap=43.2),
    "fg3a": StatMemory("decay", 13.76, half_life=24.23, season=0.9996, team=0.5327, cap=26.4),
    "fta": StatMemory("decay", 116.3, half_life=62.81, season=0.9976, team=0.9055, cap=62.5),
    "ast": StatMemory("decay", 31.36, half_life=54.95, season=0.9958, team=0.5425, cap=52.3),
    "oreb": StatMemory("decay", 84.55, half_life=81.86, season=0.6569, team=0.9999, cap=2.03),
    "tov": StatMemory("decay", 291.4, half_life=154.3, season=0.768, team=0.7933, cap=74.2),
    "dreb": StatMemory("decay", 84.51, half_life=48.32, season=0.6751, team=0.9885, cap=1.79),
    "stl": StatMemory("decay", 475.5, half_life=110.2, season=0.858, team=0.9442, cap=1.45),
    "blk": StatMemory("decay", 90.51, half_life=90.39, season=0.9995, team=1.0, cap=39.5),
    "pf": StatMemory("decay", 80.24, half_life=18.17, season=1.0, team=0.8423, cap=0.827),
    "fg3_pct": StatMemory("decay", 68.58, half_life=2288, season=0.896, team=0.9994, cap=2.18),
    "mpg": StatMemory("decay", 0.1357, half_life=6.686, season=0.9999, team=0.1313, cap=11.5),
}
NBA_PACE_KALMAN: dict[str, StatMemory] = {
    "pts": StatMemory("kalman", 157.2, drift=8.163e-06, season=1.125e-06, team=0.0008935, cap=104.0),
    "fga": StatMemory("kalman", 102.1, drift=2.108e-05, season=4.542e-08, team=0.002225, cap=75.5),
    "fg3a": StatMemory("kalman", 31.53, drift=4.144e-05, season=6.731e-08, team=0.002317, cap=56.6),
    "fta": StatMemory("kalman", 344.1, drift=5.839e-06, season=2.064e-07, team=0.0002564, cap=92.2),
    "ast": StatMemory("kalman", 47.24, drift=8.442e-06, season=6.611e-07, team=0.001299, cap=94.7),
    "oreb": StatMemory("kalman", 115.9, drift=2.956e-06, season=3.351e-06, team=2.526e-07, cap=89.6),
    "tov": StatMemory("kalman", 659.2, drift=1.838e-06, season=0.0002481, team=0.0001758, cap=1.8),
    "dreb": StatMemory("kalman", 136.9, drift=3.839e-06, season=0.0004426, team=7.587e-05, cap=18.1),
    "stl": StatMemory("kalman", 609.8, drift=6.474e-07, season=6.788e-05, team=2.23e-05, cap=9.94),
    "blk": StatMemory("kalman", 129.8, drift=3.499e-06, season=3.933e-09, team=1.711e-06, cap=71.1),
    "pf": StatMemory("kalman", 135.3, drift=5.875e-06, season=2.85e-08, team=0.0004825, cap=60.9),
    "fg3_pct": StatMemory("kalman", 82.4, drift=2.466e-07, season=0.000487, team=1.938e-07, cap=194.0),
    "mpg": StatMemory("kalman", 0.212, drift=0.02272, season=5.46e-06, team=0.2888, cap=42.7),
}


def league_on_day(games: pl.DataFrame, *, days: int = LEAGUE_DAYS, pad_days: int = LEAGUE_PAD_DAYS) -> pl.DataFrame:
    """The games table with every total measured against the league of the last weeks.

    The totals of the table are less the league's rate over the season so far. Within a season that rate drifts: in some,
    fewer fouls are called late. What the league was above it over the last ``days`` days is taken out too. Only games up
    to a row's own day are read, so later games never change it.

    Args:
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` output, adjusted for schedule or not.
        days: Length of the window, the day itself included.
        pad_days: Average days, at the rate of the season so far, mixed into the window.

    Returns:
        ``games`` with new ``{stat}_x``.

    Example:
        Before the forecasts::

            inputs = PaceInputs(league_on_day(games), bio, mix, coaches, season=2026)
    """
    day = games["game_date"].cast(pl.Int32).to_numpy().astype(np.int64)
    seasons = games["season"].to_numpy()
    parts = []
    for y in np.unique(seasons):
        rows = np.flatnonzero(seasons == y)
        at = day[rows] - day[rows].min()
        played = np.cumsum(np.bincount(at) > 0)[at]  # days with games so far
        parts.append((rows, at, np.maximum(at - days + 1, 0), played))
    new = {}
    for s in STAT_EXPOSURE:
        x, n, rate = (games[f"{s}_{k}"].to_numpy().astype(np.float64) for k in ("x", "n", "lg"))
        total, clean = x + rate * n, x.copy()  # a day's rate is not the next day's, so the window adds up plain totals
        for rows, at, first, played in parts:
            sums = [np.r_[0.0, np.cumsum(np.bincount(at, weights=v[rows]))] for v in (total, n)]
            made, seen = (c[at + 1] - c[first] for c in sums)
            above = made - rate[rows] * seen
            clean[rows] -= n[rows] * above / np.maximum(seen + pad_days * sums[1][at + 1] / played, 1e-9)
        new[f"{s}_x"] = clean
    return games.with_columns(pl.Series(c, v) for c, v in new.items())


class PaceInputs(RoleInputs):
    """What a combiner reads, with a stat's speed, a player's absence and his coach.

    Five columns are added to each stat's features: the stat's fast average less its own, that step less the one before
    it (fast less own, less own less slow), the log of days since the last game, the log of games under the coach of
    the day, and whether that coach is new to the player.

    Args:
        games: As for :class:`~sportsdataverse.nba.nba_stat_role.RoleInputs`.
        bio: As there.
        mix: As there.
        coaches: One row per run of games of a head coach: ``season``, ``team_id``, ``coach_id`` and ``first_date``.
        season: As there.
        first: As there.
        decay: The decaying average per stat.
        kalman: The Kalman filter per stat.

    Example:
        A combiner that reads them::

            inputs = PaceInputs(league_on_day(games), bio, mix, coaches, season=2026)
            combiner = fit_stat_combiner(inputs, 2026)
    """

    def __init__(
        self,
        games: pl.DataFrame,
        bio: pl.DataFrame,
        mix: pl.DataFrame,
        coaches: pl.DataFrame,
        *,
        season: int,
        first: int = FIRST_SEASON - 2,
        decay: Mapping[str, StatMemory] = NBA_PACE_DECAY,
        kalman: Mapping[str, StatMemory] = NBA_PACE_KALMAN,
    ) -> None:
        super().__init__(games, bio, mix, season=season, first=first, decay=decay, kalman=kalman)
        self._pace = [
            {s: dataclasses.replace(decay[s], half_life=decay[s].half_life * span) for s in STAT_EXPOSURE}
            for span in PACE_SPANS
        ]
        self._pace_states = [
            {s: stat_state(self.seq, self._x[s], self._n[s], m[s]) for s in STAT_EXPOSURE} for m in self._pace
        ]
        self._runs = (
            coaches.select(
                pl.col("team_id", "season").cast(pl.Int64),
                day=pl.col("first_date").cast(pl.Utf8).str.slice(0, 10).str.to_date().cast(pl.Int32).cast(pl.Int64),
                coach=pl.col("coach_id").cast(pl.Utf8).rank("dense").cast(pl.Int64),
            )
            .with_columns(  # a season's first coach also counts before its first game
                day=pl.when(pl.col("day") == pl.col("day").min().over("team_id", "season")).then(0).otherwise("day")
            )
            .sort("day")
        )
        self._team = games["team_id"].cast(pl.Int64).to_numpy()
        self._coach = self._coach_on(self._team, self.seq.day, self.seq.season)
        together = pl.DataFrame({"player": self.seq.pid, "coach": self._coach})
        self._coach_games = (
            together.select(pl.int_range(1, pl.len() + 1).over("player", "coach")).to_series().to_numpy()
        )

    def _coach_on(self, team: np.ndarray, day: np.ndarray, season: np.ndarray) -> np.ndarray:
        """Who coaches each team on a day, -1 when unknown."""
        asked = pl.DataFrame({"row": np.arange(len(team)), "team_id": team, "season": season, "day": day})
        known = (
            asked.with_columns(pl.col("team_id", "season", "day").cast(pl.Int64))
            .sort("day")
            .join_asof(self._runs, on="day", by=["team_id", "season"], strategy="backward", check_sortedness=False)
            .sort("row")
        )
        coach: np.ndarray = known["coach"].fill_null(-1).to_numpy()
        return coach

    def features(self, rows: np.ndarray, day: np.ndarray | int, season: np.ndarray | int) -> dict[str, np.ndarray]:
        """Each stat's feature matrix at ``day``: :meth:`RoleInputs.features` and the five columns of the pace."""
        out: dict[str, np.ndarray] = super().features(rows, day, season)
        days, seasons = np.broadcast_to(np.asarray(day), rows.shape), np.broadcast_to(np.asarray(season), rows.shape)
        away = np.log1p((days - self.seq.day[rows]).astype(np.float64))
        now = self._coach_on(self._team[rows], days, seasons)
        new = (now != self._coach[rows]) & (now >= 0) & (self._coach[rows] >= 0)
        games = np.log1p(np.where(new, 0, self._coach_games[rows]).astype(np.float64))
        for s, x in out.items():
            fast, slow = (
                stat_rate(self.seq, state[s], rows, days, seasons, memory[s])
                for state, memory in zip(self._pace_states, self._pace, strict=True)
            )
            out[s] = np.column_stack([x, fast - x[:, 0], fast - 2.0 * x[:, 0] + slow, away, games, new])
        return out
