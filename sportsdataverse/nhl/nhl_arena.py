"""Shot locations corrected for how each arena's scorer records them.

NHL shot locations are entered by hand, and some buildings place shots nearer the net than others: in 2009-10 the
average rink was 1.5 feet off, and Madison Square Garden 9.5. The gap has shrunk since (0.4 feet in 2025-26).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

__all__ = ["nhl_arena_adjusted_shots"]

_KEYS = ("game_id", "event_id")
_REQUIRED = ("game_id", "season", "event_id", "event_type", "event_team_abbr", "home_abbr", "away_abbr")
_PLACE = ("x_fixed", "y_fixed")
_UNBLOCKED = ("SHOT", "MISSED_SHOT", "GOAL")
_GOAL_LINE_X, _BLUE_LINE_X, _BOARDS_Y = 89.0, 25.0, 42.5
#: The 2020 playoffs were all played in Toronto and Edmonton, so the home team says nothing about the rink.
_BUBBLE = 201903
#: Points of the distance distribution that are matched, and the fewest shots a rink and its team's road games need.
_QUANTILES = np.linspace(0.02, 0.98, 49)
_MIN_SHOTS = 500

_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "event_id": pl.Int64(),
    "distance": pl.Float64(),
    "arena_adjusted_distance": pl.Float64(),
    "arena_adjusted_x": pl.Float64(),
    "arena_adjusted_y": pl.Float64(),
    "arena_adjusted_x_abs": pl.Float64(),
    "arena_adjusted_y_abs": pl.Float64(),
}


def _shots(pbp: pl.DataFrame) -> pl.DataFrame:
    """Unblocked shots with their distance from the net attacked, and whether they are corrected: from the
    offensive zone, in the home team's own rink.
    """
    y = pl.col("y_fixed").cast(pl.Float64)
    own_rink = pl.col("game_id") // 10_000 != _BUBBLE
    own = pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1.0).otherwise(-1.0)
    return (
        pbp.filter(pl.col("event_type").is_in(_UNBLOCKED) & pl.col("x_fixed").is_not_null() & y.is_not_null())
        .select(*_KEYS, "season", "home_abbr", "away_abbr", _own=own, _x=pl.col("x_fixed").cast(pl.Float64) * own, _y=y)
        .with_columns(distance=((_GOAL_LINE_X - pl.col("_x")) ** 2 + pl.col("_y") ** 2).sqrt())
        .with_columns(_zone=(pl.col("_x") > _BLUE_LINE_X) & (pl.col("_x") < _GOAL_LINE_X) & own_rink)
    )


def _gap(home: np.ndarray, road: np.ndarray) -> tuple[np.ndarray, np.ndarray, float]:
    """Distances recorded at a rink, the change that matches the road distribution, and the mean gap's variance."""
    at = np.quantile(home, _QUANTILES)
    noise = float(home.var() / len(home) + road.var() / len(road))
    return at, np.quantile(road, _QUANTILES) - at, noise


def _season_shifts(shots: pl.DataFrame) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """Each rink's distance change for one season, shrunk by how much of the spread between rinks is chance."""
    zone = shots.filter(pl.col("_zone"))
    gaps = {}
    for team in zone["home_abbr"].drop_nulls().unique().sort():
        home = zone.filter(pl.col("home_abbr") == team)["distance"].to_numpy()
        road = zone.filter(pl.col("away_abbr") == team)["distance"].to_numpy()
        if min(len(home), len(road)) >= _MIN_SHOTS:
            gaps[team] = _gap(home, road)
    if len(gaps) < 2:
        return {}
    spread = float(np.var([g[1].mean() for g in gaps.values()], ddof=1))
    noise = float(np.mean([g[2] for g in gaps.values()]))
    keep = max(0.0, 1.0 - noise / spread) if spread > 0 else 0.0
    return {team: (at, change * keep) for team, (at, change, _) in gaps.items()}


def nhl_arena_adjusted_shots(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Shot distance and location with each arena's recording habit taken out.

    The method is the one Schuckers and Curro proposed: the distances recorded in a team's home games are matched,
    quantile by quantile, to those in the same team's road games, and the shot is moved along its own line to the net.
    Each season is fitted on its own, and every rink's change is shrunk by the share of the spread between rinks that
    chance explains, so a season whose rinks agree is left almost alone. Pass whole seasons: a rink with fewer than
    500 offensive-zone shots, or a team with fewer on the road, isn't changed.

    Args:
        pbp: ``load_nhl_pbp_full()`` plays, one or more whole seasons.
        return_as_pandas: Return pandas instead of polars.

    Returns:
        polars.DataFrame: one row per unblocked shot with a location. ``distance`` is as recorded, in feet from the
        middle of the goal line; the ``arena_adjusted_*`` columns are corrected. ``arena_adjusted_x`` and
        ``arena_adjusted_y`` are on the rink as ``x_fixed`` and ``y_fixed`` are, and the ``_abs`` ones drop the sign.
        Shots from outside the offensive zone, or from behind the goal line, keep their location, and so do all shots
        of the 2020 playoffs, which were played in two rinks. Other neutral-site games count as home games. No shot
        is moved past the boards.

    Raises:
        ValueError: ``pbp`` lacks a column this needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_arena_adjusted_shots
            shots = nhl_arena_adjusted_shots(load_nhl_pbp_full([2012]))

        Pipeline next step (one line)::

            shots.with_columns(moved=pl.col("arena_adjusted_distance") - pl.col("distance")).describe()

        See Also:
            * `fastRhockey`_ -- the R package for the same data
            * `Schuckers and Curro (2013)`_ -- the method

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
        .. _Schuckers and Curro (2013): http://www.statsportsconsulting.com/main/wp-content/uploads/Schuckers_Curro_MIT_Sloan_THoR.pdf
    """
    missing = [c for c in (*_REQUIRED, *_PLACE) if c not in pbp.columns]
    if missing:
        raise ValueError(f"nhl_arena_adjusted_shots: pbp is missing columns {missing}")
    parts = []
    for (_season,), season in _shots(pbp).group_by("season", maintain_order=True):
        change = np.zeros(season.height)
        rink, distance = season["home_abbr"].to_numpy(), season["distance"].to_numpy()
        for team, (at, by) in _season_shifts(season).items():
            here = (rink == team) & season["_zone"].to_numpy()
            change[here] = np.interp(distance[here], at, by)
        # out along its line a shot stops at the side boards, unless it was recorded past them
        wide = np.abs(season["_y"].to_numpy())
        most = distance * np.maximum(_BOARDS_Y / np.where(wide > 0, wide, np.nan), 1.0)
        moved = np.fmin(np.maximum(distance + change, 0.0), most)
        parts.append(season.with_columns(arena_adjusted_distance=pl.Series(moved)))
    if not parts:
        out = pl.DataFrame(schema=_SCHEMA)
    else:
        scale = pl.when(pl.col("distance") > 0).then(pl.col("arena_adjusted_distance") / pl.col("distance"))
        x = (_GOAL_LINE_X - (_GOAL_LINE_X - pl.col("_x")) * scale.otherwise(1.0)) * pl.col("_own")
        y = pl.col("_y") * scale.otherwise(1.0)
        out = (
            pl.concat(parts)
            .with_columns(arena_adjusted_x=x, arena_adjusted_y=y)
            .with_columns(arena_adjusted_x_abs=pl.col("arena_adjusted_x").abs(), arena_adjusted_y_abs=y.abs())
            .select(pl.col(c).cast(t) for c, t in _SCHEMA.items())
        )
    return _as_pandas(out) if return_as_pandas else out
