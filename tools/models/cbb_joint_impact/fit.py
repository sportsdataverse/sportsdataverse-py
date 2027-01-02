"""Fit the settings on what comes next: the games after February 1, and the next season's games.

Each target counts its margins and its lineups, as the professional model's newest fit does
(``tools/models/joint_impact/margin_lineup.py``)::

    sum of e^2 / (2 * GAME_VARIANCE) over games + WEIGHT * sum of (points - forecast)^2 / (2 * variance) over possessions

plus a weak pull toward the values the search starts from. Gauss-Newton with numerical derivatives; one process a core.
The processes are forked, which is safe here because nothing in them touches polars.
"""

from __future__ import annotations

import multiprocessing as mp
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
from scipy.sparse import csr_matrix

from tools.models.cbb_joint_impact.model import Params, Rated, Year, carried, design, run
from tools.models.cbb_rating_remodel.inputs import Array, Ints, Stints

WEIGHT = 0.1  #: how much a possession counts beside a margin; the professional model's, not fitted here
GAME_VARIANCE = 130.0  #: of a game's margin around a good forecast; sets the margins' scale, a priori

#: Setting, its scale, and how far from the start it may reasonably be (one deviation on that scale). A pair is two.
SEARCH: tuple[tuple[str, str, float], ...] = (
    ("season_var", "log", 1.0),
    ("noise_scale", "log", 0.5),
    ("miss_var", "log", 1.0),
    ("box_var", "log", 1.0),
    ("box_poss_var", "log", 1.0),
    ("entry_var", "log", 1.0),
    ("miss_carry", "share", 1.0),
    ("keep", "share", 1.5),
    ("box_stretch", "plain", 0.5),
    ("box_low", "pair", 2.0),
    ("second", "pair", 1.0),
    ("third", "pair", 1.0),
    ("fourth", "pair", 1.0),
    ("freshman", "pair", 2.0),
    ("other", "pair", 2.0),
    ("entry_low", "pair", 2.0),
    ("entry_team", "plain", 0.5),
    ("entry_conference", "plain", 0.5),
    ("young_speed", "plain", 1.0),
    ("move_speed", "plain", 1.0),
    ("move_share", "plain", 0.5),
    ("moved", "pair", 1.0),
    ("luck_share", "unit", 0.5),
    ("together", "unit", 0.5),
)


@dataclass
class Target:
    """Games to forecast, reduced: columns are offense, defense, home edge, level."""

    gram: csr_matrix
    points: Array
    variance: float
    games: csr_matrix  #: a row a game, margins per unit of each column
    margin: Array


@dataclass
class Forecast:
    """Ratings for one target's people, and how far its margins then miss."""

    z: Array
    miss: Array


def target(s: Stints, *, later: bool) -> Target:
    """The games after February 1 (``later``) or all of them, points as they were scored."""
    rows = ~s.early if later else np.ones(len(s.n), dtype=bool)
    x, n, side = design(s, rows), s.n[rows], s.side[rows]
    weighted = x.multiply(n[:, None]).tocsr()
    y = 100.0 * s.pts[rows] / n
    number = np.unique(s.game[rows], return_inverse=True)[1]
    count = int(number.max()) + 1
    add: csr_matrix = csr_matrix((side * n / 100.0, (number, np.arange(len(n)))), (count, len(n)))
    return Target(
        (x.T @ weighted).tocsr(),
        weighted.T @ y,
        float(np.mean(n * (y - np.average(y, weights=n)) ** 2)),
        (add @ x).tocsr(),
        np.bincount(number, side * s.pts[rows], count),
    )


def pack(p: Params) -> Array:
    out: list[float] = []
    for name, kind, _ in SEARCH:
        v = getattr(p, name)
        if kind == "pair":
            out += v
        else:
            out.append({"log": np.log, "share": lambda u: np.log(u / (1.0 - u))}.get(kind, float)(v))
    packed: Array = np.array(out)
    return packed


def unpack(x: Array) -> Params:
    found: dict[str, object] = {}
    at = 0
    for name, kind, _ in SEARCH:
        if kind == "pair":
            found[name], at = (float(x[at]), float(x[at + 1])), at + 2
            continue
        v, at = float(x[at]), at + 1
        found[name] = float(
            {"log": np.exp(v), "share": 1.0 / (1.0 + np.exp(-v)), "unit": np.clip(v, 0, 1)}.get(kind, v)
        )
    return Params(**found)  # type: ignore[arg-type]


WIDE = np.array([w for _, kind, w in SEARCH for _ in range(2 if kind == "pair" else 1)])
UNIT = tuple(name for name, kind, _ in SEARCH if kind == "unit")
NAMES = [f"{name}{end}" for name, kind, _ in SEARCH for end in (("_o", "_d") if kind == "pair" else ("",))]


def _zero(*names: str) -> dict[str, float]:
    return dict.fromkeys((n for n in NAMES if n in names or n[:-2] in names), 0.0)


#: The steps, each as what to hold (on the scale of the search) so that it does nothing.
WITHOUT: dict[str, dict[str, float]] = {
    "class_year": _zero("second", "third", "fourth", "young_speed"),
    "transfers": _zero("move_speed", "move_share", "moved"),
    "newcomers_team_and_conference": _zero("entry_team", "entry_conference"),
    "lasting_miss": {"miss_var": float(np.log(1e-6)), "miss_carry": 0.0},
    "teammates_together": _zero("together"),
    "lineups": {"noise_scale": float(np.log(1e4))},
    "box_score": {"box_var": float(np.log(1e6))},
}


def look_ahead(last: Rated, y: Year, p: Params) -> Array:
    """What ``last`` says of everyone in ``y`` before its first game: 2 x people."""
    out: Array = carried(last.belief, y, p)[0][0]
    return out


Forecasts = dict[tuple[str, int], Forecast]


@dataclass
class Problem:
    """Seasons, and which of them are forecast: ``feb`` their later games, ``ahead`` all of their games."""

    years: dict[int, Year]
    people: int
    later: dict[int, Target]
    whole: dict[int, Target]

    def forecasts(self, p: Params, feb: Sequence[int], ahead: Sequence[int]) -> Forecasts:
        """By target. Runs the filter once through the last season needed."""
        last = max([*feb, *(y - 1 for y in ahead)])
        rated = run({y: v for y, v in self.years.items() if y <= last}, p, self.people, tuple(feb))
        out = {}
        for season in feb:
            r = rated[season]["feb"]
            out["later", season] = self._against(self.later[season], np.r_[r.o, r.d, r.home, r.level])
        for season in ahead:
            r = rated[season - 1]["end"]
            z = np.r_[look_ahead(r, self.years[season], p).ravel(), r.home, r.level]
            out["next", season] = self._against(self.whole[season], z)
        return out

    def _against(self, t: Target, z: Array) -> Forecast:
        return Forecast(z, t.margin - t.games @ z)

    def target(self, key: tuple[str, int]) -> Target:
        return (self.later if key[0] == "later" else self.whole)[key[1]]


def parts(problem: Problem, found: Forecasts, x: Array, start: Array) -> Array:
    """The loss as margins, lineups (already weighted, less what no forecast changes) and the pull to the start."""
    margins = lineups = 0.0
    for key, f in found.items():
        t = problem.target(key)
        margins += float(f.miss @ f.miss) / (2.0 * GAME_VARIANCE)
        lineups += float(f.z @ (t.gram @ f.z) - 2.0 * f.z @ t.points) / (2.0 * t.variance)
    parts: Array = np.array([margins, WEIGHT * lineups, 0.5 * float((((x - start) / WIDE) ** 2).sum())])
    return parts


_PROBLEM: Problem | None = None


def _job(job: tuple[Array, tuple[int, ...], tuple[int, ...]]) -> Forecasts:
    assert _PROBLEM is not None
    x, feb, ahead = job
    return _PROBLEM.forecasts(unpack(x), feb, ahead)


def _gauss_newton(
    problem: Problem,
    here: Forecasts,
    x: Array,
    centre: Array,
    on: Ints,
    forecasts: Callable[[list[Array]], list[Forecasts]],
) -> Array:
    """The step for the settings in ``on``, at most one and a half deviations each."""
    tries, by = [], []
    for i in on:
        h = 0.1 * WIDE[i]
        if NAMES[i] in UNIT and x[i] + h > 1.0:
            h = -h
        tried = x.copy()
        tried[i] += h
        tries.append(tried)
        by.append(h)
    found = forecasts(tries)
    left = np.diag(1.0 / WIDE[on] ** 2)
    right = ((x - centre) / WIDE**2)[on]
    for key, at in here.items():
        t = problem.target(key)
        dz = np.column_stack([(f[key].z - at.z) / h for f, h in zip(found, by, strict=True)])
        dm = t.games @ dz
        left += WEIGHT / t.variance * dz.T @ (t.gram @ dz) + dm.T @ dm / GAME_VARIANCE
        right += WEIGHT / t.variance * dz.T @ (t.gram @ at.z - t.points) - dm.T @ at.miss / GAME_VARIANCE
    step: Array = -np.linalg.solve(left, right).clip(-1.5 * WIDE[on], 1.5 * WIDE[on])
    return step


def solve(
    problem: Problem,
    feb: tuple[int, ...],
    ahead: tuple[int, ...],
    *,
    start: Params | None = None,
    held: Mapping[str, float] | None = None,
    steps: int = 8,
    workers: int = 4,
) -> tuple[Params, list[list[float]]]:
    """The settings that best forecast the targets, and the loss on the way there.

    Args:
        problem: the seasons.
        feb: seasons whose later games count.
        ahead: seasons forecast from the one before.
        start: where the search starts.
        held: settings by :data:`NAMES` that stay at a value of their own, to take a step out.
        steps: most Gauss-Newton steps.
        workers: processes.
    """
    global _PROBLEM
    _PROBLEM = problem
    centre = pack(Params())
    x = pack(start or Params())
    on: Ints = np.flatnonzero([name not in (held or {}) for name in NAMES])
    for name, value in (held or {}).items():
        x[NAMES.index(name)] = centre[NAMES.index(name)] = value
    with mp.get_context("fork").Pool(workers) as pool:

        def forecasts(tries: list[Array]) -> list[Forecasts]:
            return pool.map(_job, [(t, feb, ahead) for t in tries], chunksize=1)

        here = forecasts([x])[0]
        losses = [parts(problem, here, x, centre)]
        for _ in range(steps):
            step = np.zeros(len(x))
            step[on] = _gauss_newton(problem, here, x, centre, on, forecasts)
            ahead_x = [_inside(x + a * step) for a in (1.0, 0.6, 0.3, 0.1)]
            found_all = forecasts(ahead_x)
            scored = [parts(problem, f, t, centre) for f, t in zip(found_all, ahead_x, strict=True)]
            best = int(np.argmin([v.sum() for v in scored]))
            gain = float(losses[-1].sum() - scored[best].sum())
            if gain <= 0.0:
                break
            x, here = ahead_x[best], found_all[best]
            losses.append(scored[best])
            print("  loss", np.round(losses[-1], 2), "gain", round(gain, 2), flush=True)
            if gain < 0.1:
                break
    return unpack(x), [[round(float(v), 2) for v in part] for part in losses]


def _inside(x: Array) -> Array:
    out = x.copy()
    for name in UNIT:
        out[NAMES.index(name)] = np.clip(out[NAMES.index(name)], 0.0, 1.0)
    return out


def problem_of(seasons: Mapping[int, Stints], years: dict[int, Year], people: int) -> Problem:
    """:class:`Problem` with every season as a possible target."""
    return Problem(
        years,
        people,
        {y: target(s, later=True) for y, s in seasons.items() if "feb" in years[y].looks},
        {y: target(s, later=False) for y, s in seasons.items()},
    )
