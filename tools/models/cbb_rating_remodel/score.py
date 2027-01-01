"""How far ratings miss the margin of games they have not seen, the same way for every version."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints, Stints
from tools.models.cbb_rating_remodel.model import Fit

DRAWS, SEED = 2000, 20261225
#: A player with no earlier rating counts as a fifth of this share of his team's last rating.
UNRATED_CARRY = 0.8


@dataclass
class Miss:
    """Per game: squared error times possessions, and possessions."""

    error: Array
    n: Array


def misses(s: Stints, rows: Flags, o: Array, d: Array, fit: Fit) -> Miss:
    """Error on the margin of every ten-player stint in ``rows``, per 100 possessions, both ends together, by game."""
    n, side = s.n[rows], s.side[rows]
    edge = side if fit.home_everywhere else s.edge[rows]
    rate = fit.level + o[s.off[rows]].sum(1) - d[s.dfn[rows]].sum(1) + fit.home * edge
    floors, at = np.unique(s.floor[rows], return_inverse=True)
    size = len(floors)
    gap = np.bincount(at, side * (s.pts[rows] - rate * n / 100.0), size)
    poss = np.bincount(at, n, size)
    game: Ints = np.zeros(size, dtype=np.int64)
    game[at] = s.game[rows]
    error, total = np.bincount(game, 1e4 * gap**2 / poss), np.bincount(game, poss)
    return Miss(error[total > 0], total[total > 0])


def later_games(s: Stints, feb: Fit) -> Miss:
    """Ratings as of February 1 on the games after it."""
    return misses(s, ~s.early, feb.o, feb.d, feb)


def next_season(s: Stints, last: Fit, unrated: Fit) -> Miss:
    """Last season's final ratings on all of this season's games.

    ``unrated`` supplies the team ratings newcomers stand on, so that every version treats them alike. Two fits can put
    their zero in different places (the league's scoring level takes up the rest), so those team ratings are moved onto
    the scale of ``last``: an average team's newcomers count as a fifth of an average lineup there.
    """
    j: Ints = np.fromiter((last.at.get(c, -1) for c in s.people), np.int64, len(s.people))
    at = {t: i for i, t in enumerate(unrated.stints.teams)}
    t = np.array([at.get(s.teams[i], -1) for i in s.team])
    mine, theirs = last.stints, unrated.stints
    base = []
    for team, value, ids, side in (
        (unrated.team.o, last.o, mine.off, theirs.off_team),
        (unrated.team.d, last.d, mine.dfn, theirs.def_team),
    ):
        lineup = np.average(value[ids].sum(1), weights=mine.n)
        average = np.average(team[side], weights=theirs.n)
        base.append((lineup + np.where(t >= 0, UNRATED_CARRY * (team[t] - average), 0.0)) / 5.0)
    o, d = np.where(j >= 0, last.o[j], base[0]), np.where(j >= 0, last.d[j], base[1])
    return misses(s, np.ones(len(s.n), dtype=bool), o, d, last)


def compare(new: dict[int, Miss], old: dict[int, Miss]) -> dict[str, Any]:
    """New minus old squared error per possession (below zero is better), with a 95% range over whole games."""
    gap = np.concatenate([new[y].error - old[y].error for y in new])
    n = np.concatenate([new[y].n for y in new])
    rng = np.random.default_rng(SEED)
    draws = np.empty(DRAWS)
    for i in range(DRAWS):
        pick = rng.integers(0, len(gap), len(gap))
        draws[i] = gap[pick].sum() / n[pick].sum()
    seasons = {y: float((new[y].error - old[y].error).sum() / new[y].n.sum()) for y in new}
    return {
        "difference": float(gap.sum() / n.sum()),
        "low": float(np.quantile(draws, 0.025)),
        "high": float(np.quantile(draws, 0.975)),
        "seasons_better": sum(v < 0 for v in seasons.values()),
        "seasons": seasons,
    }


def passes(later: dict[str, Any], following: dict[str, Any]) -> bool:
    """The rule written down before any result: clearly better later in the season, and not worse the season after."""
    return bool(
        later["high"] < 0
        and later["seasons_better"] >= 2 * len(later["seasons"]) / 3
        and (following["difference"] <= 0 or following["low"] <= 0)
    )


def team_sums(fit: Fit, within: float = 1.0) -> float:
    """Share of teams whose players, weighted by possessions, add up to the team's rating within ``within`` points."""
    s, size = fit.stints, len(fit.stints.teams)
    total = np.zeros(size)
    for ids, team, value in ((s.off, s.off_team, fit.o), (s.dfn, s.def_team, fit.d)):
        total += np.bincount(team, s.n * value[ids].sum(1), size) / np.maximum(np.bincount(team, s.n, size), 1.0)
    return float(np.mean(np.abs(total - fit.team.o - fit.team.d) <= within))
