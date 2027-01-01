"""The scores of the daily rating beside the published blend, and the final test.

The pass rule was written before any result (2026-12-31) and is :func:`verdict`. The final test reads the games of
2027 from :data:`FROZEN` on and all of 2028, once, after the 2028 title games.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating import fit as blended
from tools.models.cbb_blended_rating.data import Season, split
from tools.models.cbb_blended_rating.model import Constants, blend
from tools.models.cbb_daily_rating.rating import Daily, Year, earlier, final_ratings, weekly
from tools.models.cbb_rating_remodel import score
from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints
from tools.models.cbb_rating_remodel.model import Fit
from tools.models.cbb_rating_remodel.rivals import as_fit

#: No setting has changed since this day, and no game from it on was looked at before.
FROZEN = date(2027, 1, 2)
FINAL = (2027, 2028)
DRAWS, SEED = 10_000, 20270102
FIRST_WEEKS = np.timedelta64(28, "D")
GROUPS = ("transfer", "freshman", "first_weeks")


@dataclass
class Scored:
    """Squared error of both ratings on one morning's next four weeks, a row per game."""

    season: int
    day: date
    game: Ints
    new: Array
    old: Array
    n: Array


def published(
    seasons: dict[int, Season], data: dict[int, Year], k: Constants, targets: tuple[int, ...]
) -> dict[int, dict[date, Fit]]:
    """The published blended rating with its committed constants, as of the same mornings."""
    _, finals = blended.walk(seasons, k, k.starting, [])
    out: dict[int, dict[date, Fit]] = {}
    last = None
    for y in sorted(seasons):
        season, past = seasons[y], [finals[q] for q in (y - 1, y - 2) if q in finals]
        if y in targets:
            out[y] = {}
            for day in data[y].mornings():
                seen, later = split(season, day - timedelta(days=1))
                look = blended.look_at(seen, later, k, last, past)
                rating = blend(look.seen, look.features, look.team, k.starting, k)
                out[y][day] = as_fit(rating, look.team, data[y].stints)
        nothing = replace(season, stints=season.stints.clear(), box=season.box.clear())
        last = blended.look_at(season, nothing, k, last, past).team
    return out


def beside(
    data: dict[int, Year],
    k: Daily,
    rival: dict[int, dict[date, Fit]],
    start: dict[int, date] | None = None,
) -> tuple[list[Scored], dict[str, list[Scored]], dict[int, Fit]]:
    """Both ratings on every morning (from ``start`` on, by season): all stints, each group's stints, and the finals."""
    finals = final_ratings(data, lambda _: k, max(rival))
    every: list[Scored] = []
    groups: dict[str, list[Scored]] = {g: [] for g in GROUPS}
    for y in rival:
        s = data[y].stints
        opening: Flags = data[y].day < data[y].day.min() + FIRST_WEEKS
        marked = {
            "transfer": on_floor(data[y], transfers(data[y], finals)),
            "freshman": on_floor(data[y], s.freshman),
            "first_weeks": opening,
        }
        begin = (start or {}).get(y)
        for day, fit in weekly(data, y, finals, k):
            if begin is not None and day < begin:
                continue
            rows, theirs = data[y].after(day), rival[y][day]
            every.append(scored(y, day, fit, theirs, rows))
            for name, mark in marked.items():
                if (rows & mark).any():
                    groups[name].append(scored(y, day, fit, theirs, rows & mark))
    return every, groups, finals


def scored(season: int, day: date, new: Fit, old: Fit, rows: Flags) -> Scored:
    s = new.stints
    a, b = (score.misses(s, rows, f.o, f.d, f) for f in (new, old))
    return Scored(season, day, np.unique(s.game[rows]), a.error, b.error, a.n)


def transfers(year: Year, finals: dict[int, Fit]) -> Flags:
    """Players whose last season, one or two years back, was at another school."""
    s = year.stints
    out: Flags = np.zeros(len(s.people), dtype=bool)
    known = out.copy()
    team = np.array(s.teams, dtype=object)[s.team]
    for old in earlier(finals, s.season)[:2]:
        at = np.array([old.at.get(p, -1) for p in s.people])
        new = (at >= 0) & ~known
        out[new] = np.array(old.stints.teams, dtype=object)[old.stints.team[at[new]]] != team[new]
        known |= new
    return out


def on_floor(year: Year, mark: Flags) -> Flags:
    """Stints of every ten-player floor with a marked player on either side, both ends together."""
    s = year.stints
    out: Flags = mark[s.off].any(1) | mark[s.dfn].any(1)
    return out


def difference(rows: list[Scored], draw: Callable[[np.random.Generator], list[Array]], draws: int) -> dict[str, Any]:
    """New minus old squared error per possession, below zero is better, with the 95% range over resampled weights."""
    gap = np.concatenate([r.new - r.old for r in rows])
    n = np.concatenate([r.n for r in rows])
    rng = np.random.default_rng(SEED)
    sample = np.empty(draws)
    for i in range(draws):
        w = np.concatenate(draw(rng))
        sample[i] = (w * gap).sum() / (w * n).sum()
    seasons = {
        y: float(
            sum((r.new - r.old).sum() for r in rows if r.season == y) / sum(r.n.sum() for r in rows if r.season == y)
        )
        for y in sorted({r.season for r in rows})
    }
    return {
        "difference": float(gap.sum() / n.sum()),
        "low": float(np.quantile(sample, 0.025)),
        "high": float(np.quantile(sample, 0.975)),
        "seasons": seasons,
    }


def by_conference(
    rows: list[Scored], data: dict[int, Year], conferences: pl.DataFrame
) -> Callable[[np.random.Generator], list[Array]]:
    """Weights for :func:`difference`: whole conferences drawn again within each season.

    A game belongs half to either side's conference. ``conferences`` is ``season, team, conference``; a team without
    one stands for itself.
    """
    codes, sizes = {}, {}
    for y in {r.season for r in rows}:
        s = data[y].stints
        known = dict(conferences.filter(pl.col("season") == y).select("team", "conference").iter_rows())
        names = [known.get(t) or f"team {t}" for t in s.teams]
        at = {c: i for i, c in enumerate(sorted(set(names)))}
        mine = np.array([at[c] for c in names])
        size = int(s.game.max()) + 1
        pair: Ints = np.zeros((size, 2), dtype=np.int64)
        pair[s.game, 0], pair[s.game, 1] = mine[s.off_team], mine[s.def_team]
        codes[y], sizes[y] = pair, len(at)

    def draw(rng: np.random.Generator) -> list[Array]:
        count = {y: np.bincount(rng.integers(0, c, c), minlength=c) for y, c in sorted(sizes.items())}
        return [count[r.season][codes[r.season][r.game]].mean(1) for r in rows]

    return draw


def compare(
    rows: list[Scored],
    groups: dict[str, list[Scored]],
    data: dict[int, Year],
    conferences: pl.DataFrame,
    draws: int = DRAWS,
) -> dict[str, Any]:
    """The whole comparison and each group's."""
    out = {"all": difference(rows, by_conference(rows, data, conferences), draws)}
    for name, part in groups.items():
        if part:
            out[name] = difference(part, by_conference(part, data, conferences), draws)
    return {**out, "mornings": len(rows), "error": _errors(rows)}


def _errors(rows: list[Scored]) -> dict[str, dict[int, float]]:
    return {
        side: {
            y: float(
                sum(getattr(r, side).sum() for r in rows if r.season == y)
                / sum(r.n.sum() for r in rows if r.season == y)
            )
            for y in sorted({r.season for r in rows})
        }
        for side in ("new", "old")
    }


def verdict(report: dict[str, Any]) -> bool:
    """Better pooled, for certain, and in every season; no group of stints measurably worse."""
    whole = report["all"]
    return bool(
        whole["high"] < 0
        and all(v < 0 for v in whole["seasons"].values())
        and all(report[g]["low"] <= 0 for g in GROUPS if g in report)
    )
