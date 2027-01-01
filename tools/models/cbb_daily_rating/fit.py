"""Fit the slopes of players and rosters together, and write and read the settings."""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import date
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.model import BOX_FEATURES, MOMENT_MINUTES
from tools.models.cbb_daily_rating.memory import Memories, as_of
from tools.models.cbb_daily_rating.rating import (
    TEAM_TERMS,
    Daily,
    Year,
    box_features,
    earlier,
    final_ratings,
    slope_products,
    weekly,
)
from tools.models.cbb_rating_remodel import score
from tools.models.cbb_rating_remodel.inputs import Array
from tools.models.cbb_rating_remodel.model import Fit, Settings, slopes

FITTED = tuple(range(2013, 2020))
#: Chosen on :data:`FITTED` only, each season with the slopes of the other six: the lowest error among the values that
#: leave 95% (men) or 94% (women) of teams within a point of their players' sum in every season.
CHOSEN: dict[str, dict[str, float]] = {
    "mens": {"team_lambda": 2e4, "rating_lambda": 16667.0},
    "womens": {"team_lambda": 1e4, "rating_lambda": 2e4},
}
PENALTIES = (1e1, 1e2, 1e3, 1e4, 1e5, 1e6)
ROUNDS = 3
SIDES = ("offense", "defense")
Products = dict[int, tuple[Array, Array]]


def box_moments(
    data: dict[int, Year], memories: Memories, seasons: tuple[int, ...] = FITTED
) -> dict[str, tuple[float, float]]:
    """Mean and spread of the remembered box features at the end of a season, over players with real minutes."""
    parts = []
    for y in seasons:
        played = data[y].stints.box.group_by("person_id").agg(pl.col("minutes").sum())
        regular = played.filter(pl.col("minutes") >= MOMENT_MINUTES)
        rates = box_features(as_of(data[y].states), memories.minutes_per_possession)
        parts.append(rates.join(regular, on="person_id", how="semi"))
    pool = pl.concat(parts)
    return {c: (float(pool[c].mean()), float(pool[c].std())) for c in BOX_FEATURES}


def products(data: dict[int, Year], finals: dict[int, Fit], k: Daily, seasons: tuple[int, ...]) -> Products:
    """:func:`rating.slope_products` added up over each season's mornings."""
    out = {}
    for y in seasons:
        past = earlier(finals, y)
        parts = [slope_products(data[y], day, past, k) for day in data[y].mornings()]
        out[y] = (np.sum([p[0] for p in parts], axis=0), np.sum([p[1] for p in parts], axis=0))
    return out


def held_out(p: Products, penalty: float) -> float:
    """What is left of the squared error (less a constant) when each season gets the other seasons' slopes."""
    total = 0.0
    for y, (xx, xy) in p.items():
        b = slopes([v for other, v in p.items() if other != y], penalty)
        total += float(b @ xx @ b - 2.0 * b @ xy)
    return total


def with_slopes(k: Daily, b: Array) -> Daily:
    size = 2 * len(k.base.use)
    return replace(k, players=b[:size], teams=b[size:])


def fit_slopes(
    data: dict[int, Year],
    base: Settings,
    memories: Memories,
    seasons: tuple[int, ...] = FITTED,
    penalties: tuple[float, ...] = PENALTIES,
) -> tuple[Daily, dict[int, Daily], float]:
    """Slopes from all ``seasons``, the ones that leave each season out, and the ridge penalty.

    Earlier ratings are inputs of later ones, so ratings and slopes take turns for :data:`ROUNDS` rounds.
    """
    last = max(seasons)
    size = 2 * len(base.use)
    k = Daily(base, memories, box_moments(data, memories, seasons), np.zeros(size), np.zeros(2 * len(TEAM_TERMS)))
    penalty = penalties[0]
    finals = final_ratings(data, lambda _: k, last)
    for _ in range(ROUNDS):
        p = products(data, finals, k, seasons)
        penalty = min(penalties, key=lambda v: held_out(p, v))
        k = with_slopes(k, slopes(list(p.values()), penalty))
        finals = final_ratings(data, lambda _, now=k: now, last)  # type: ignore[misc]
    p = products(data, finals, k, seasons)
    others = {y: with_slopes(k, slopes([v for z, v in p.items() if z != y], penalty)) for y in seasons}
    return k, others, penalty


def weekly_miss(data: dict[int, Year], season: int, finals: dict[int, Fit], k: Daily) -> dict[date, score.Miss]:
    """Every morning's ratings on the four weeks after it, by game."""
    s = data[season].stints
    return {
        day: score.misses(s, data[season].after(day), fit.o, fit.d, fit) for day, fit in weekly(data, season, finals, k)
    }


def write_daily(league: str, k: Daily, penalty: float, seasons: tuple[int, ...] = FITTED) -> dict[str, Any]:
    """The settings as plain JSON types, every slope by name. :func:`rating.read_daily` reads them back."""

    def by_name(b: Array, names: tuple[str, ...]) -> dict[str, dict[str, float]]:
        half = len(names)
        return {side: dict(zip(names, map(float, b[i * half :]))) for i, side in enumerate(SIDES)}

    return {
        "league": league,
        "fitted_on": list(seasons),
        "penalty": penalty,
        "base": asdict(k.base),
        "memories": asdict(k.memories),
        "moments": {c: list(v) for c, v in k.moments.items()},
        "slopes": {"players": by_name(k.players, k.base.use), "teams": by_name(k.teams, TEAM_TERMS)},
    }
