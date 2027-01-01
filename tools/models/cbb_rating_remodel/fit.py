"""Fit what the walk doesn't: on-floor padding, the starting values' own error, and the width of the ranges.

The other settings were chosen in the study by the written pass rule (:data:`CHOSEN`). Box moments, the slope penalty
and the team carry-over are the published blend's.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import numpy as np

from tools.models.cbb_blended_rating.fit import Z80
from tools.models.cbb_blended_rating.model import Constants
from tools.models.cbb_rating_remodel.inputs import Array, Stints
from tools.models.cbb_rating_remodel.model import (
    BOX_PRIOR_ONLY,
    FEATURES,
    ON_FLOOR,
    Settings,
    _floor_totals,
    _positions,
)
from tools.models.cbb_rating_remodel.walk import Walked, walk

#: Chosen on 2016 to 2020 and 2022. Box minutes are the published blend's, and so is the men's team penalty. The
#: women's other two are lighter pulls: with a third of the published lineup penalty too few women's teams added up to
#: their team rating within a point (59% to 78%, the gate asks for 90%).
CHOSEN: dict[str, dict[str, float]] = {
    "mens": {"box_minutes": 25.0, "team_lambda": 1e4, "rating_lambda": 1e5 / 3.0},
    "womens": {"box_minutes": 100.0, "team_lambda": 5e3, "rating_lambda": 2e4},
}
#: ``blend`` reads everything. ``rapm`` is lineup results with a box score prior: no earlier rating, no playing time.
VERSIONS: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "blend": (FEATURES, (0.75,)),
    "rapm": (BOX_PRIOR_ONLY, (0.75, 0.5625)),
}
FLOOR_SEASONS = (2013, 2014, 2015)
PADS, MEMORIES = (0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4), (0.0, 0.25, 0.5, 0.75, 1.0)
#: Seasons the errors and ranges are fitted on. 2019, 2020 and 2022 test them.
ERROR_SEASONS = (2016, 2017, 2018)
ENOUGH = 1000.0  #: possessions, both ends, for a range to be fitted or shown


def _floor_error(seasons: dict[int, Stints], name: str, pad: float, memory: float) -> float:
    """Squared error of padded on-floor points per possession as of February 1 on the possessions after it."""
    error = weight = 0.0
    for y in FLOOR_SEASONS:
        s = seasons[y]
        points, poss = _floor_totals(s, s.early)[name]
        over, total = points - points.sum() / poss.sum() * poss, poss.copy()
        for back in (1, 2, 3):
            old = seasons.get(y - back)
            if old is None or memory == 0.0:
                break
            p, q = _floor_totals(old, np.ones(len(old.n), dtype=bool))[name]
            j = _positions(s.people, {c: i for i, c in enumerate(old.people)})
            over[j >= 0] += memory**back * (p - p.sum() / q.sum() * q)[j[j >= 0]]
            total[j >= 0] += memory**back * q[j[j >= 0]]
        later_points, later = _floor_totals(s, ~s.early)[name]
        played = later > 0
        n = later[played]
        guess = (over / (total + pad))[played]
        seen = later_points[played] / n - later_points.sum() / later.sum()
        error += float((n * (seen - guess + np.average(guess, weights=n)) ** 2).sum())
        weight += float(n.sum())
    return error / weight


def floor_padding(seasons: dict[int, Stints]) -> dict[str, tuple[float, float]]:
    """Padding in possessions and the weight of a season back for both on-floor inputs, from a fixed grid."""
    out = {}
    for name in ON_FLOOR:
        medians = []
        for y in FLOOR_SEASONS:
            poss = _floor_totals(seasons[y], np.ones(len(seasons[y].n), dtype=bool))[name][1]
            medians.append(float(np.median(poss[poss > 0])))
        typical = float(np.mean(medians))
        grid = [(share * typical, memory) for share in PADS for memory in MEMORIES]
        scores = [_floor_error(seasons, name, pad, memory) for pad, memory in grid]
        out[name] = grid[int(np.argmin(scores))]
    return out


def settings(
    league: str, published: Constants, on_floor: dict[str, tuple[float, float]], start_error: float = 0.0
) -> dict[str, Settings]:
    """Both versions' settings."""
    return {
        name: Settings(
            moments=published.moments,
            team_carry=published.team_carry,
            alpha=published.alpha,
            on_floor=on_floor,
            use=use,
            earlier=earlier,
            start_error=start_error,
            box_minutes=CHOSEN[league]["box_minutes"],
            team_lambda=CHOSEN[league]["team_lambda"],
            rating_lambda=CHOSEN[league]["rating_lambda"],
        )
        for name, (use, earlier) in VERSIONS.items()
    }


def start_error(halves: tuple[dict[int, Walked], dict[int, Walked]]) -> float:
    """Variance of a full season's net starting value, from ratings built apart on odd and on even games.

    Two halves differ by twice a half season's variance, and a full season has half of that variance.
    """
    gaps = []
    for y in ERROR_SEASONS:
        a, b = halves[0][y].end, halves[1][y].end
        both = np.array([(possessions(f.stints, whole=True) > 0) for f in (a, b)]).all(axis=0)
        gaps.append(((a.start_o + a.start_d - b.start_o - b.start_d)[both]) ** 2)
    return round(float(np.concatenate(gaps).mean()) / 4.0, 3)


def possessions(s: Stints, *, whole: bool) -> Array:
    """Each player's possessions, both ends, through February 1 or over the whole season."""
    rows = np.ones(len(s.n), dtype=bool) if whole else s.early
    totals = _floor_totals(s, rows)
    out: Array = totals["on_o"][1] + totals["on_d"][1]
    return out


def range_misses(rated: dict[int, Walked]) -> dict[str, dict[int, Array]]:
    """How far February 1 ratings end up from the season's final and the next season's final one, in standard errors.

    Only players with :data:`ENOUGH` possessions by February 1, and for the next season that many there too.
    """
    out: dict[str, dict[int, Array]] = {"season_end": {}, "next_season": {}}
    for y, r in rated.items():
        if r.feb is None or r.feb.se is None:
            continue
        net, enough = r.feb.o + r.feb.d, possessions(r.feb.stints, whole=False) >= ENOUGH
        out["season_end"][y] = (np.abs(r.end.o + r.end.d - net) / r.feb.se)[enough]
        if y + 1 in rated:
            after = rated[y + 1].end
            j = _positions(r.feb.stints.people, after.at)
            there = (j >= 0) & (possessions(after.stints, whole=True)[j] >= ENOUGH) & enough
            out["next_season"][y] = (np.abs((after.o + after.d)[j] - net) / r.feb.se)[there]
    return out


def range_scales(misses: dict[str, dict[int, Array]]) -> tuple[dict[str, float], dict[str, dict[int, float]]]:
    """What to multiply the standard error by so an 80% range holds 80% on :data:`ERROR_SEASONS`, and how often that
    range then holds in every later season."""
    scales, held = {}, {}
    for kind, by_season in misses.items():
        fitted = np.concatenate([v for y, v in by_season.items() if y in ERROR_SEASONS])
        scales[kind] = float(np.quantile(fitted, 0.8)) / Z80
        held[kind] = {
            y: float(np.mean(v <= Z80 * scales[kind])) for y, v in by_season.items() if y not in ERROR_SEASONS
        }
    return scales, held


def fit_all(
    league: str,
    seasons: dict[int, Stints],
    half: Callable[[int], dict[int, Stints]],
    published: Constants,
    tested: tuple[int, ...] = (2019, 2020, 2022),
) -> tuple[dict[str, Settings], dict[str, dict[str, object]]]:
    """Every fitted setting, in order. ``half(0)`` and ``half(1)`` give the seasons built from even and odd games only."""
    floor = floor_padding(seasons)
    first = settings(league, published, floor)["blend"]
    last = max(ERROR_SEASONS)
    halves = [walk({y: s for y, s in half(p).items() if y <= last}, first)[0] for p in (0, 1)]
    chosen = settings(league, published, floor, start_error((halves[0], halves[1])))
    ranges: dict[str, dict[str, object]] = {}
    for name, k in chosen.items():
        rated, _ = walk(seasons, k, errors=(*ERROR_SEASONS, *tested))
        scales, held = range_scales(range_misses(rated))
        ranges[name] = {"scale": scales, "held": held}
    return chosen, ranges


def with_settings(saved: dict[str, object]) -> Settings:
    """:class:`Settings` back from JSON, where tuples have become lists."""
    k = Settings(**saved)  # type: ignore[arg-type]
    pairs = {c: (v[0], v[1]) for c, v in k.moments.items()}
    return replace(
        k,
        moments=pairs,
        on_floor={c: (v[0], v[1]) for c, v in k.on_floor.items()},
        use=tuple(k.use),
        earlier=tuple(k.earlier),
    )
