"""Opponent adjustment for football chain maps: what a drive is worth in a split once both teams are taken out."""

from __future__ import annotations

import numpy as np
import polars as pl

from sportsdataverse.analytics.chain_maps import _on_chain, _split

__all__ = ["chain_adjusted_splits"]


def _other_games(points: np.ndarray, split: np.ndarray, sides: list[np.ndarray], games: np.ndarray) -> np.ndarray:
    """What each unit's offense and defense add, from least squares on all the other games (codes from 0)."""
    n, k, t = len(points), int(split.max()) + 1, int(max(s.max() for s in sides)) + 1
    x = np.zeros((n, k + 2 * t))
    for at, codes in zip((0, k, k + t), (split, *sides), strict=True):
        x[np.arange(n), at + codes] = 1
    # the tiny ridge only picks one of the equal solutions; ratings are then centered on the average team
    left, right = x.T @ x + 1e-6 * np.eye(k + 2 * t), x.T @ points
    out = np.empty(n)
    for g in range(int(games.max()) + 1):
        i = np.flatnonzero(games == g)
        normal = left - x[i].T @ x[i]
        rating = np.linalg.solve(normal, right - x[i].T @ points[i])[k:].reshape(2, t)
        # a team with no other game is not in the average, and counts as an average team itself
        seen = (np.diag(normal)[k:] > 0.5).reshape(2, t)
        rating = np.where(seen, rating - rating.mean(axis=1, where=seen, keepdims=True), 0.0)
        out[i] = rating[0, sides[0][i]] + rating[1, sides[1][i]]
    return out


def chain_adjusted_splits(steps: pl.DataFrame, by: str, *, min_games: int = 4) -> pl.DataFrame:
    """What a drive is worth in each split, adjusted for the offense and the defense on the field.

    Good teams lead more often, so "Leading by 9+" in ``chain_starts`` is partly a list of good offenses against
    poor defenses. Here every offense and defense is rated in points a drive, by least squares with the split in the
    model, from its games other than the one at hand. A split's adjusted value is the mean of points less both ratings,
    shifted so that all drives keep their real mean. Leaving the game out matters: a team leads because of what it
    already did that day, and a rating that includes that day takes too much off.

    Args:
        steps: one season of ``football_chain_steps(..., teams=True)``. Ratings hold for the whole frame, so do not
            pool seasons.
        by: a split column that stays the same through a drive: ``"score_state"``, ``"where_started"`` or
            ``"how_started"``.
        min_games: teams with fewer games share one rating (lower-division visitors in college). At least 2.

    Returns:
        polars.DataFrame: ``split``, ``split_value``, ``units``, ``games``, ``points_per_unit`` (as ``chain_starts``
        gives it), ``adjusted_points_per_unit`` and ``std_error`` (of the adjusted value, drives of a game taken
        together; it leaves out the error of the ratings; null for a split seen in one game). Drives with no known
        opponent are left out.

    Raises:
        ValueError: if a team column is missing, ``by`` changes inside a unit or is not a split, ``min_games`` is under
            2, or no team has that many games.

    Note:
        Checked on 2021 to 2025. In college, last season's plain values for ``score_state`` miss this season's drives by
        about 0.6 points once the teams are known (too high when leading, too low when trailing); the adjusted ones
        miss by 0.01. In simulated seasons where the score changes nothing, the plain values still show 0.5 points
        either way and the adjusted ones none. In the NFL both gaps are about a third of that.

        Only the two teams are taken out. Field position, time left, garbage time and home field stay in, so
        ``how_started`` still carries where the drive began. The values describe a season and are not causes.

    Example:
        Quick start::

            from sportsdataverse.analytics.chain_adjust import chain_adjusted_splits
            from sportsdataverse.analytics.chain_maps import FOOTBALL_COLUMNS, football_chain_steps
            from sportsdataverse.cfb import load_cfb_pbp
            pbp = load_cfb_pbp([2025]).select(FOOTBALL_COLUMNS["cfb"])
            steps = football_chain_steps(pbp, "cfb", teams=True)
            chain_adjusted_splits(steps, "score_state")

        See Also:
            * `cfbfastR`_ -- college football in R
            * `nflfastR`_ -- the NFL in R

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _nflfastR: https://www.nflfastr.com
    """
    if not {"offense", "defense"} <= set(steps.columns):
        raise ValueError("steps needs offense and defense: call football_chain_steps(..., teams=True)")
    if by in ("offense", "defense"):
        raise ValueError(f"by={by!r} is a team, which is what the adjustment takes out")
    if min_games < 2:
        raise ValueError(f"min_games must be at least 2, not {min_games}: a team is rated on its other games")
    s = _split(_on_chain(steps), by)
    if s.height and s.group_by("unit").agg(pl.col("split_value").n_unique())["split_value"].max() != 1:
        raise ValueError(f"{by!r} changes inside a drive, so a drive has no single value of it")
    u = s.filter((pl.col("step") == 0) & pl.col("offense").is_not_null() & pl.col("defense").is_not_null())
    played = pl.concat([u.select("game_id", team=c) for c in ("offense", "defense")]).unique()
    known = played.group_by("team").len().filter(pl.col("len") >= min_games)["team"].sort().to_list()
    if not known:
        raise ValueError(f"no team has {min_games} games in steps, so there is nothing to rate teams on")
    # one code per rated team, and one for all the others together when there are any
    sides = u.select(pl.when(pl.col(c).is_in(known)).then(pl.col(c)).alias(c) for c in ("offense", "defense"))
    code = {team: i for i, team in enumerate([*known, None] if sum(sides.null_count().row(0)) else known)}
    ranks = u.select(pl.col("split_value", "game_id").rank("dense").cast(pl.Int64) - 1)
    ratings = _other_games(
        u["tail"].to_numpy(),
        ranks["split_value"].to_numpy(),
        [np.array([code[team] for team in sides[c]]) for c in sides.columns],
        ranks["game_id"].to_numpy(),
    )
    level = pl.col("tail").mean() - pl.col("rest").mean()
    return (
        u.with_columns(rest=pl.col("tail") - pl.Series(ratings))
        .with_columns(adjusted=pl.col("rest") + level)
        .with_columns(off=pl.col("adjusted") - pl.col("adjusted").mean().over("split_value"))
        .group_by("split", "split_value", "game_id")
        .agg(pl.len().cast(pl.Int64).alias("n"), pl.col("tail", "adjusted", "off").sum())
        .group_by("split", "split_value")
        .agg(
            units=pl.col("n").sum(),
            games=pl.len().cast(pl.Int64),
            points_per_unit=pl.col("tail").sum() / pl.col("n").sum(),
            adjusted_points_per_unit=pl.col("adjusted").sum() / pl.col("n").sum(),
            # one game has no spread of its own to measure
            std_error=pl.when(pl.len() > 1).then(
                ((pl.col("off") ** 2).sum() * pl.len() / (pl.len() - 1.0)).sqrt() / pl.col("n").sum()
            ),
        )
        .sort("split_value")
    )
