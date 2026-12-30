"""Fit the blended college rating's constants on 2012 to 2022, in season order.

Coefficients come from closed-form ridge regressions on the stints after February 1. Because last season's rating
is itself a blended rating, the walk runs twice: once with box-only starting values, then with the fitted ones.
:func:`tune` picks the few settings from fixed grids, each by its error on those same later stints.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.data import Season, split
from tools.models.cbb_blended_rating.model import (
    FEATURES,
    Constants,
    Gram,
    Rating,
    blend,
    gram,
    held_out_gain,
    player_features,
    ridge,
    team_only,
    team_rating,
)
from tools.models.cbb_blended_rating.score import game_errors

#: History only in 2012 (nothing before it) and 2021 (short season: used as 2022's past, never as a target).
FIT_TARGETS = [2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022]


TEAM_LAMBDAS, TEAM_CARRY = (3000.0, 10000.0, 30000.0, 100000.0), (0.5, 0.8, 1.0)
BOX_MINUTES, ALPHAS = (0.0, 25.0, 50.0, 100.0, 200.0), (1e3, 1e4, 1e5, 1e6)
BLEND_LAMBDAS = (3000.0, 10000.0, 30000.0, 100000.0)
#: The 80% range reaches this many standard errors either way in a normal world.
Z80 = 1.2815515655446004


def cutoff(season: int) -> date:
    """The pass rule's split: games through February 1 are seen."""
    return date(season, 2, 1)


@dataclass
class Look:
    """One target season at the cutoff: what was seen, what came later, and everything rated from what was seen."""

    seen: Season
    later: Season
    team: pl.DataFrame
    features: pl.DataFrame
    intercept: float
    hca: float
    past: "list[Rating]"
    whole: "Look | None" = None  #: the same season with every game seen (``later`` is then empty)


def look_at(seen: Season, later: Season, k: Constants, last_team: "pl.DataFrame | None", past: "list[Rating]") -> Look:
    team, mu, hca = team_rating(seen.stints, k, last_team)
    return Look(seen, later, team, player_features(seen, team, past, k), mu, hca, past)


def walk(
    seasons: "dict[int, Season]", k: Constants, name: str, targets: "list[int]"
) -> "tuple[dict[int, Look], dict[int, Rating]]":
    """Go through ``seasons`` in order. Returns each target's :class:`Look` and every season's final blend.

    A season's final rating uses all of its games, and feeds only later seasons.
    """
    looks: "dict[int, Look]" = {}
    finals: "dict[int, Rating]" = {}
    last_team: "pl.DataFrame | None" = None
    for year in sorted(seasons):
        past = [finals[y] for y in (year - 1, year - 2) if y in finals]
        season = seasons[year]
        whole = look_at(
            season, replace(season, stints=season.stints.clear(), box=season.box.clear()), k, last_team, past
        )
        if year in targets:
            looks[year] = replace(look_at(*split(season, cutoff(year)), k, last_team, past), whole=whole)
        finals[year] = blend(season, whole.features, whole.team, name, k)
        last_team = whole.team
    return looks, finals


def grams(looks: "dict[int, Look]", name: str) -> "dict[int, Gram]":
    return {y: gram(v.later, v.features, FEATURES[name], v.intercept, v.hca) for y, v in looks.items()}


def fit_coefficients(seasons: "dict[int, Season]", k: Constants, targets: "list[int]") -> Constants:
    """``k`` with fitted coefficients for all three feature sets."""
    k = replace(k, coef={**k.coef, "box": [0.0] * (2 * len(FEATURES["box"]))})
    looks, _ = walk(seasons, k, "box", targets)
    k = replace(k, coef={n: ridge(list(grams(looks, n).values()), k.alpha).tolist() for n in FEATURES})
    looks, _ = walk(seasons, k, "P1", targets)
    return replace(k, coef={n: ridge(list(grams(looks, n).values()), k.alpha).tolist() for n in FEATURES})


def error(looks: "dict[int, Look]", rate: "Callable[[Look], Rating]") -> float:
    """Squared error per possession on the later stints of every look."""
    games = pl.concat([game_errors(v.later, rate(v)) for v in looks.values()])
    return float(games["sse"].sum()) / float(games["poss"].sum())


def tune(seasons: "dict[int, Season]", k: Constants, targets: "list[int]") -> "tuple[Constants, dict[str, object]]":
    """Pick every setting from its grid, then fit the coefficients. Returns the constants and what each grid scored.

    Order: team rating, box shrinkage, coefficient penalty, blend penalty. Each is chosen with the earlier ones fixed.
    """
    tried: "dict[str, object]" = {}
    team_scores = {}
    for lam in TEAM_LAMBDAS:
        for carry in TEAM_CARRY:
            c = replace(k, team_lambda=lam, team_carry=carry)
            last, looks = None, {}
            for year in sorted(seasons):
                if year in targets:
                    seen, later = split(seasons[year], cutoff(year))
                    team, mu, hca = team_rating(seen.stints, c, last)
                    people = seen.people.join(team, on="team", how="left").fill_null(0.0)
                    looks[year] = Look(seen, later, team, people, mu, hca, [])
                last, _, _ = team_rating(seasons[year].stints, c, last)
            team_scores[(lam, carry)] = error(looks, lambda v: team_only(v.features, v.intercept, v.hca))
    lam, carry = min(team_scores, key=team_scores.__getitem__)
    k = replace(k, team_lambda=lam, team_carry=carry)
    tried["team"] = {f"{a:g}/{b:g}": v for (a, b), v in team_scores.items()}

    k = replace(k, blend_lambda=10000.0, coef={"box": [0.0] * (2 * len(FEATURES["box"]))})
    looks, _ = walk(seasons, k, "box", targets)
    gains = {}
    for minutes in BOX_MINUTES:
        c = replace(k, box_minutes=minutes)
        fresh = {y: replace(v, features=player_features(v.seen, v.team, v.past, c)) for y, v in looks.items()}
        gs = list(grams(fresh, "P1").values())
        for alpha in ALPHAS:
            gains[(minutes, alpha)] = held_out_gain(gs, alpha)
    minutes, alpha = max(gains, key=gains.__getitem__)
    k = replace(k, box_minutes=minutes, alpha=alpha)
    tried["box_minutes/alpha"] = {f"{a:g}/{b:g}": v for (a, b), v in gains.items()}

    k = fit_coefficients(seasons, k, targets)
    looks, _ = walk(seasons, k, "P1", targets)
    scores: "dict[tuple[str, float], float]" = {}
    for name in ("P1", "P2"):
        for lam in BLEND_LAMBDAS:
            c = replace(k, blend_lambda=lam)

            def blended(v: Look, name: str = name, c: Constants = c) -> Rating:
                return blend(v.seen, v.features, v.team, name, c)

            scores[(name, lam)] = error(looks, blended)
    tried["blend_lambda"] = {f"{name}/{lam:g}": v for (name, lam), v in scores.items()}
    # The plan's rule: the simpler starting values ship unless the fuller ones beat them.
    starting = "P1" if min(v for (n, _), v in scores.items() if n == "P1") < min(
        v for (n, _), v in scores.items() if n == "P2"
    ) else "P2"  # fmt: skip
    lam = min(BLEND_LAMBDAS, key=lambda x: scores[(starting, x)])
    k = replace(k, blend_lambda=lam, starting=starting)
    return fit_coefficients(seasons, k, targets), tried


def range_misses(early: Rating, late: Rating, minimum: int = 1000) -> np.ndarray:
    """``|later rating - rating| / its standard error`` for players with ``minimum`` possessions when first rated.

    For point 5 the later rating is the same season's final blended rating.
    Each matched player counts once. A missing later row has no comparison.
    Malformed pairs raise instead of counting as misses or changing the denominator.
    """
    eligible = early.players.filter(pl.col("off_poss") + pl.col("def_poss") >= minimum)
    paired = eligible.join(
        late.players.select("person_id", pl.col("rapm_net").alias("late")), on="person_id", how="inner", validate="1:1"
    )
    misses: np.ndarray = ((paired["late"] - paired["rapm_net"]).abs() / paired["rapm_net_se"]).to_numpy()
    errors = paired["rapm_net_se"].to_numpy()
    if not np.isfinite(misses).all() or not np.isfinite(errors).all() or (errors <= 0).any():
        raise ValueError("expected finite paired ratings and positive standard errors")
    return misses


def range_scale(misses: np.ndarray) -> float:
    """The factor on the solver's standard error that makes the 80% range hold 80% of later ratings.

    The solver treats the starting value as known, so its own standard error is not a usable range by itself.
    """
    return float(np.quantile(misses, 0.8) / Z80)
