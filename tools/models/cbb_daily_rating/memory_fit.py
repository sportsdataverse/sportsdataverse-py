"""Fit how long each box stat is remembered, and where careers start.

Every week of a season, each player's estimate is tested on his next four weeks. What fades an estimate is searched
for; where careers start and how players change from class to class is linear in the estimate, so least squares gives
it exactly for every try. Whether a stat's games are measured against the opponent is chosen on later seasons than the
ones it was fitted on.
"""

from __future__ import annotations

from collections.abc import Iterable

import numpy as np
import polars as pl
from scipy.optimize import minimize

from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints
from tools.models.cbb_daily_rating.memory import ENTRY, STATS, STEPS, Careers, Memories, Memory

FITTED = tuple(range(2012, 2020))
#: The opponent question is fitted on the first five seasons and settled on the other three.
TRIED, SETTLED = FITTED[:5], FITTED[5:]
WEEKS, LAST_START, STALE = 4, 6, 365
DAY_KEY = 100_000
SEARCH = {"maxfev": 70, "xatol": 0.02, "fatol": 1e-7}


class Ahead:
    """Every rating date with every player known by then, and where his next four weeks begin and end."""

    def __init__(self, c: Careers) -> None:
        self.careers, games = c, c.games
        self.key = c.person * DAY_KEY + c.day
        rows, stops, dates, seasons = [], [], [], []
        opening = {}
        for y in np.unique(c.season):
            days = c.day[c.season == y]
            opening[int(y)] = int(days.min())
            if y < min(FITTED):
                continue
            for t in range(int(days.min()), int(days.max()) - LAST_START, 7):
                known = np.flatnonzero(c.day < t)
                known = known[np.r_[c.person[known][1:] != c.person[known][:-1], True]] if len(known) else known
                known = known[c.day[known] >= t - STALE]
                stop = np.searchsorted(self.key, c.person[known] * DAY_KEY + t + 7 * WEEKS)
                plays = stop > known + 1
                known, stop = known[plays], stop[plays]
                same = c.season[known + 1] == y
                known, stop = known[same], stop[same]
                rows.append(known)
                stops.append(stop)
                dates.append(np.full(len(known), t))
                seasons.append(np.full(len(known), y))
        self.rows, self.stops, self.dates, self.seasons = (np.concatenate(v) for v in (rows, stops, dates, seasons))
        self.under_way = c.season[self.rows] == self.seasons
        self.opening: Ints = np.array([opening[int(y)] for y in c.season])
        both = games.select("season", "contest_id", "team").join(
            games.select("season", "contest_id", pl.col("team").alias("other")).unique(),
            on=["season", "contest_id"],
            how="left",
            maintain_order="left",
        )
        self.other = both.filter(pl.col("team") != pl.col("other"))["other"]
        if len(self.other) != games.height:
            raise ValueError("a game without exactly two teams")

    def future(self, stat: str, adjusted: bool) -> tuple[Array, Array]:
        """The next four weeks' total beyond the league's rate (and the opponents' effect known by then), and count."""
        c, (top, bottom) = self.careers, STATS[stat]
        n = c.games[bottom].to_numpy()
        beyond = c.games[top].to_numpy() - n * c.games[f"{stat}_league"].to_numpy()
        count, total = self._between(n), self._between(beyond)
        if adjusted:
            for week in range(WEEKS):
                effect = np.r_[0.0, np.cumsum(n * self._opponent_then(stat, week))]
                person = c.person[self.rows] * DAY_KEY + self.dates
                first, stop = (np.searchsorted(self.key, person + 7 * w) for w in (week, week + 1))
                total = total - (effect[stop] - effect[first])
        return total, count

    def _between(self, x: Array) -> Array:
        sums = np.r_[0.0, np.cumsum(x)]
        out: Array = sums[self.stops] - sums[self.rows + 1]
        return out

    def _opponent_then(self, stat: str, week: int) -> Array:
        """Each game's opponent effect as it stood on the rating date ``week`` weeks before the game's own week."""
        games, c = self.careers.games, self.careers
        then = self.opening + 7 * ((c.day - self.opening) // 7 - week)
        faced = (
            pl.DataFrame(
                {
                    "season": games["season"],
                    "other": self.other,
                    "day": games["game_date"],
                    "effect": games[f"{stat}_opponent"],
                }
            )
            .unique(["season", "other", "day"])
            .sort("day")
        )
        asked = pl.DataFrame(
            {
                "at": np.arange(len(then)),
                "season": games["season"],
                "other": self.other,
                "day": pl.Series(then.astype(np.int32)).cast(pl.Date),
            }
        ).sort("day")
        #: A team's effect only moves on its own game days, so its next game's value is the one that stood on the date.
        found = asked.join_asof(faced, on="day", by=["season", "other"], strategy="forward", check_sortedness=False)
        effect: Array = found.sort("at")["effect"].fill_null(0.0).to_numpy()
        return effect

    def columns(self, estimates: Array, pick: Flags) -> Array:
        """Estimates on the picked rating dates. Before a season's first game the step into the class counts already."""
        rows = self.rows[pick]
        out: Array = estimates[rows].copy()
        out[:, 1 + len(ENTRY) :] += self.careers.steps[rows + 1] * ~self.under_way[pick][:, None]
        return out


def fit_stat(a: Ahead, stat: str, adjusted: bool, seasons: Iterable[int]) -> tuple[Array, Array]:
    """``pad, day, season, school`` and the means of one stat."""
    total, count = a.future(stat, adjusted)
    x, n = a.careers.evidence(stat, adjusted)
    pick = np.isin(a.seasons, list(seasons)) & (count > 0)
    y, root = total[pick] / count[pick], np.sqrt(count[pick])

    def solve(logs: Array) -> tuple[float, Array]:
        at = a.columns(a.careers.run(x, n, *np.exp(np.clip(logs, -25, 12))), pick)
        means = np.linalg.lstsq(at[:, 1:] * root[:, None], (y - at[:, 0]) * root, rcond=None)[0]
        return float(((root * (y - at[:, 0] - at[:, 1:] @ means)) ** 2).sum()), means

    pad = 8.0 * float(np.median(n[n > 0]))
    begin = np.log([pad, 1.0 / (pad * 200.0), 0.1 / pad, 0.1 / pad])
    plain = float(((root * y) ** 2).sum())
    simplex = np.vstack([begin, begin + 1.5 * np.eye(4)])
    found = minimize(
        lambda z: solve(z)[0] / plain, begin, method="Nelder-Mead", options={**SEARCH, "initial_simplex": simplex}
    )
    return np.exp(np.clip(found.x, -25, 12)), solve(found.x)[1]


def stat_error(a: Ahead, stat: str, adjusted: bool, fade: Array, means: Array, seasons: Iterable[int]) -> float:
    """Squared error on the next four weeks, each measured against what the version itself expects of opponents."""
    total, count = a.future(stat, adjusted)
    x, n = a.careers.evidence(stat, adjusted)
    pick = np.isin(a.seasons, list(seasons)) & (count > 0)
    at = a.columns(a.careers.run(x, n, *fade), pick)
    gap = total[pick] / count[pick] - at[:, 0] - at[:, 1:] @ means
    return float((count[pick] * gap**2).sum())


def fit_memories(games: pl.DataFrame) -> Memories:
    """Every stat's memory from the rows of :func:`memory.player_games`."""
    inches = games["ht_inches"].cast(pl.Float64).fill_null(float("nan")).to_numpy()
    height = float(np.nanmean(inches)), float(np.nanstd(inches))
    a = Ahead(Careers(games, height))
    fitted = games.filter(pl.col("season").is_in(FITTED))
    stats, league = {}, {}
    for stat, (top, bottom) in STATS.items():
        adjusted = False
        if bottom != "games":
            errors = [stat_error(a, stat, v, *fit_stat(a, stat, v, TRIED), SETTLED) for v in (False, True)]
            adjusted = errors[1] < errors[0]
        fade, means = fit_stat(a, stat, adjusted, FITTED)
        pad, day, season, school = (float(v) for v in fade)
        names = dict(zip((*ENTRY, *STEPS), map(float, means)))
        stats[stat] = Memory(pad, day, season, school, adjusted, names)
        league[stat] = float(fitted[top].sum() / fitted[bottom].sum())
    return Memories(stats, league, float(fitted["minutes"].sum() / fitted["o_poss"].sum()), height)
