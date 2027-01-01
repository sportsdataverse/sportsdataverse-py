"""Walk forward through the seasons: every slope a season uses was fitted on earlier seasons' later games."""

from __future__ import annotations

from dataclasses import dataclass, replace

import numpy as np

from tools.models.cbb_rating_remodel.inputs import Array, Flags, Stints
from tools.models.cbb_rating_remodel.model import (
    Fit,
    Settings,
    Team,
    centered,
    features,
    normal,
    player_fit,
    responses,
    slopes,
    starting_values,
    team_fit,
)

#: Seasons whose games after February 1 fit slopes. 2012 is the first with a season behind it and has no slopes of its
#: own; 2021 was short and started late.
FITTED = (2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022, 2023, 2024, 2025, 2026)
#: The first three share one fit, because nothing earlier exists. They are never scored.
FIRST = (2013, 2014, 2015)


@dataclass
class Walked:
    """A season as of February 1 (``None`` before the first fitted season) and at its end."""

    feb: Fit | None
    end: Fit


def _look(s: Stints, k: Settings, past: list[Fit], *, early: bool) -> tuple[Flags, Array, Team, Array, Array]:
    rows = s.early if early else np.ones(len(s.n), dtype=bool)
    pts = responses(s, k.luck_share if early else 0.0, early=early)
    team = team_fit(s, rows, pts, k, past[0] if past else None)
    #: Who first plays after February 1 isn't known on February 1, so heights are measured without them.
    known = replace(s, height=s.height_feb) if early else s
    f, minutes = features(known, k, team, past, early=early)
    return rows, pts, team, centered(s, f, minutes, k.use), minutes


def _rate(s: Stints, k: Settings, past: list[Fit], b: Array, *, early: bool, errors: bool = False) -> Fit:
    rows, pts, team, x, minutes = _look(s, k, past, early=early)
    #: Nor does a later return change how last season's lineups are read: until they play they keep their start.
    here = s.seen if early else None
    return player_fit(s, rows, pts, starting_values(s, team, x, b), k, past, team, minutes, errors=errors, here=here)


def _later(s: Stints, k: Settings, past: list[Fit]) -> tuple[Array, Array]:
    """What the games after February 1 say about the slopes, with the same share of luck removed."""
    _, _, team, x, _ = _look(s, k, past, early=True)
    return normal(s, ~s.early, x, team, responses(s, k.luck_share, early=False))


def walk(
    seasons: dict[int, Stints],
    k: Settings,
    *,
    fitted: tuple[int, ...] = FITTED,
    first: tuple[int, ...] = FIRST,
    start: int = 2012,
    errors: tuple[int, ...] = (),
    end_errors: tuple[int, ...] = (),
) -> tuple[dict[int, Walked], dict[int, tuple[Array, Array]]]:
    """Rate every season from ``start`` on, in order.

    Args:
        seasons: consecutive seasons by ending year.
        k: the settings.
        fitted: seasons whose later games fit slopes.
        first: the ones that share the first fit.
        start: the first season rated.
        errors: seasons whose ratings as of February 1 get standard errors (half a minute each).
        end_errors: seasons whose final ratings get them.

    Returns:
        The ratings by season, and each fitted season's cross products (add them up with :func:`model.slopes`).
    """
    years = [y for y in sorted(seasons) if y >= start]
    keep = max(k.look_back, len(k.earlier), 3)
    #: First pass: no slopes yet, so the early seasons start at a fifth of the team.
    b = np.zeros(2 * len(k.use))
    past: list[Fit] = []
    parts: dict[int, tuple[Array, Array]] = {}
    for y in [y for y in years if y <= max(first)]:
        if y in fitted:
            parts[y] = _later(seasons[y], k, past)
        past = [_rate(seasons[y], k, past, b, early=False), *past][:keep]
    opening = slopes([parts[y] for y in first if y in parts], k.alpha)

    out: dict[int, Walked] = {}
    past, parts = [], {}

    def as_of(year: int) -> Array:
        """Slopes from fitted seasons before ``year``, once three exist."""
        known = [g for y, g in parts.items() if y < year]
        return slopes(known, k.alpha) if len(known) >= 3 else opening

    for y in years:
        feb = None
        if y in fitted:
            b = as_of(y)
            parts[y] = _later(seasons[y], k, past)
            feb = _rate(seasons[y], k, past, b, early=True, errors=y in errors)
        end = _rate(seasons[y], k, past, as_of(y + 1), early=False, errors=y in end_errors)
        out[y] = Walked(feb, end)
        past = [end, *past][:keep]
    return out, parts
