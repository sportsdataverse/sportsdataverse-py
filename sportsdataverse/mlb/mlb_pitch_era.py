"""xERA + SIERA-like ③ — parametric ERA estimators from Statcast expected wOBA.

Two ERA-scale estimators, both compute-on-demand (no bundled artifact):

- :func:`x_era` — a **parametric** wOBA-to-runs conversion:
  ``x_era = league_era + ((x_woba - league_woba) / woba_scale) * pa_per_9``,
  with per-season league baselines from
  :func:`sportsdataverse.mlb.mlb_pitching_constants.get_baselines`.
- :func:`siera_like` (**experimental / provisional**) — the published SIERA
  functional form
  ``b0 + b1*k_pct + b2*bb_pct + b3*gb_pct + b4*gb_pct**2 + b5*(k_pct*gb_pct)``
  evaluated with ``mlb_pitching_constants.siera_coef``, fitted on the pitcher's
  next-season ERA (``tools/models/mlb_pitching/fit_era_siera.py``). One set of
  coefficients serves every season. It forecasts: read ``x_era``, checked against
  Savant's xERA, for how a pitcher did.

Follows the published SIERA methodology (cited as a reference; no code
copied, so no license obligation).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Union

import polars as pl

from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type, season_type_game_types
from sportsdataverse.mlb.mlb_pitching_constants import get_baselines

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports
    import pandas as pd

__all__ = ["x_era", "siera_like", "mlb_pitch_era"]

_STRIKEOUT_EVENTS = {"strikeout", "strikeout_double_play"}
_WALK_EVENTS = {"walk", "intent_walk", "hit_by_pitch"}
_GROUND_BALL_TYPES = {"ground_ball"}

_XERA_SCHEMA: dict = {"pitcher": pl.Int64, "season": pl.Int64, "x_woba": pl.Float64, "x_era": pl.Float64}
_SIERA_SCHEMA: dict = {
    "pitcher": pl.Int64,
    "season": pl.Int64,
    "k_pct": pl.Float64,
    "bb_pct": pl.Float64,
    "gb_pct": pl.Float64,
    "siera_like": pl.Float64,
}
_COMBINED_SCHEMA: dict = {
    "pitcher": pl.Int64,
    "season": pl.Int64,
    "x_woba": pl.Float64,
    "x_era": pl.Float64,
    "k_pct": pl.Float64,
    "bb_pct": pl.Float64,
    "gb_pct": pl.Float64,
    "siera_like": pl.Float64,
}


def _pitcher_rates(pitches: pl.DataFrame, season: int) -> pl.DataFrame:
    """Per-pitcher batters-faced/strikeout/walk/ground-ball rates for ``season``."""
    df = pitches.with_columns(pl.col("pitcher").cast(pl.Int64))
    pa_ending = df.filter(pl.col("events").is_not_null() & (pl.col("events") != ""))
    per_pitcher = pa_ending.group_by("pitcher").agg(
        pl.len().alias("batters_faced"),
        pl.col("events").is_in(list(_STRIKEOUT_EVENTS)).sum().alias("strikeouts"),
        pl.col("events").is_in(list(_WALK_EVENTS)).sum().alias("walks"),
    )
    if "bb_type" in df.columns:
        batted = df.filter(pl.col("bb_type").is_not_null() & (pl.col("bb_type") != ""))
        gb = batted.group_by("pitcher").agg(
            pl.len().alias("batted_balls"),
            pl.col("bb_type").is_in(list(_GROUND_BALL_TYPES)).sum().alias("ground_balls"),
        )
        per_pitcher = per_pitcher.join(gb, on="pitcher", how="left")
    else:
        per_pitcher = per_pitcher.with_columns(
            pl.lit(None, dtype=pl.Int64).alias("batted_balls"), pl.lit(None, dtype=pl.Int64).alias("ground_balls")
        )

    per_pitcher = per_pitcher.with_columns(
        (pl.col("strikeouts") / pl.col("batters_faced")).alias("k_pct"),
        (pl.col("walks") / pl.col("batters_faced")).alias("bb_pct"),
        pl.when(pl.col("batted_balls") > 0)
        .then(pl.col("ground_balls") / pl.col("batted_balls"))
        .otherwise(None)
        .alias("gb_pct"),
    )
    return per_pitcher.with_columns(pl.lit(season).cast(pl.Int64).alias("season"))


def x_era(
    pitches: pl.DataFrame, season: int, *, season_type: str = "regular", return_as_pandas: bool = False
) -> "Union[pl.DataFrame, pd.DataFrame]":
    """Parametric xERA from Statcast expected wOBA allowed.

    The frame is first cut to one season type by Savant's ``game_type``
    (:func:`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`), so
    spring training, exhibition and All-Star batted balls never count. Nothing
    is fit: a ``season_type="postseason"`` table converts postseason expected
    wOBA allowed to the ERA scale with the same regular-season league
    baselines (league ERA, league wOBA, wOBA scale, PA per 9) as the regular
    table, so the two are on one scale.

    Args:
        pitches: Raw (or feature-substrate) pitch frame carrying ``pitcher``,
            ``estimated_woba_using_speedangle`` and ``game_type``.
        season: Season year (selects the league baseline via
            :func:`sportsdataverse.mlb.mlb_pitching_constants.get_baselines`).
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``pitcher``, ``season``, ``x_woba``, ``x_era`` over the chosen season
        type's batted balls only. Empty input, or input with no rows of that
        season type, returns a zero-row frame with this schema.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_era import x_era
            out = x_era(raw_pitches, 2024)
            print(out.sort("x_era").head())

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches is not None and pitches.height > 0:
        pitches = filter_season_type(pitches, season_type)
    if pitches is None or pitches.height == 0 or "estimated_woba_using_speedangle" not in pitches.columns:
        out = pl.DataFrame(schema=_XERA_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    b = get_baselines(season)
    df = pitches.with_columns(pl.col("pitcher").cast(pl.Int64))
    batted = df.filter(pl.col("estimated_woba_using_speedangle").is_not_null())
    per_pitcher = batted.group_by("pitcher").agg(pl.col("estimated_woba_using_speedangle").mean().alias("x_woba"))
    per_pitcher = per_pitcher.with_columns(
        pl.lit(season).cast(pl.Int64).alias("season"),
        (b.league_era + ((pl.col("x_woba") - b.league_woba) / b.woba_scale) * b.pa_per_9).alias("x_era"),
    )
    out = per_pitcher.select("pitcher", "season", "x_woba", "x_era")
    return out.to_pandas() if return_as_pandas else out


def siera_like(
    pitches: pl.DataFrame, season: int, *, season_type: str = "regular", return_as_pandas: bool = False
) -> "Union[pl.DataFrame, pd.DataFrame]":
    """SIERA-like ERA estimator from K%/BB%/GB% (**experimental / provisional**).

    Evaluates the published SIERA functional form with
    ``mlb_pitching_constants.siera_coef``, fitted on next-season ERA for pitchers
    with 200 batters faced in both seasons. On 2024-2026, seasons outside the
    fit, it misses that ERA by 1.07 runs (RMSE); the average ERA misses by 1.16
    and last season's own ERA by 1.43. The walk rate adds little to it, and
    below a ground-ball rate of about 0.36 fewer ground balls lower the estimate.
    Every pitcher is scored: under about 30 batters faced, which most postseason
    lines are, the value can be far off and even negative. A pitcher
    with no batted ball, or a frame without ``bb_type``, is scored at a
    ground-ball rate of 0, which reads about 1.2 runs too low. Use
    :func:`x_era`, checked against Savant's xERA, for how a pitcher did.
    The frame is first cut to one season type by Savant's ``game_type``, as in
    :func:`x_era`.

    Args:
        pitches: Raw pitch frame carrying ``pitcher``, ``events``,
            ``game_type`` and (optionally) ``bb_type``.
        season: Season year (unused in the formula itself, carried through
            for join convenience with :func:`x_era`).
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``pitcher``, ``season``, ``k_pct``, ``bb_pct``, ``gb_pct``,
        ``siera_like`` over the chosen season type's plate appearances only.
        Empty input, or input with no rows of that season type, returns a
        zero-row frame with this schema.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_era import siera_like
            out = siera_like(raw_pitches, 2024)
            print(out.sort("siera_like").head())

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches is not None and pitches.height > 0:
        pitches = filter_season_type(pitches, season_type)
    if pitches is None or pitches.height == 0 or "events" not in pitches.columns:
        out = pl.DataFrame(schema=_SIERA_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    b = get_baselines(season)
    b0, b1, b2, b3, b4, b5 = b.siera_coef
    rates = _pitcher_rates(pitches, season)
    rates = rates.with_columns(
        (
            b0
            + b1 * pl.col("k_pct")
            + b2 * pl.col("bb_pct")
            + b3 * pl.col("gb_pct").fill_null(0.0)
            + b4 * pl.col("gb_pct").fill_null(0.0) ** 2
            + b5 * (pl.col("k_pct") * pl.col("gb_pct").fill_null(0.0))
        ).alias("siera_like")
    )
    out = rates.select("pitcher", "season", "k_pct", "bb_pct", "gb_pct", "siera_like")
    return out.to_pandas() if return_as_pandas else out


def mlb_pitch_era(
    pitches: pl.DataFrame, seasons: int, *, season_type: str = "regular", return_as_pandas: bool = False
) -> "Union[pl.DataFrame, pd.DataFrame]":
    """Combined xERA + SIERA-like estimator (model ③).

    Args:
        pitches: Raw pitch frame (from :func:`sportsdataverse.mlb.mlb_statcast_search`),
            with ``game_type``.
        seasons: Season year.
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``pitcher``, ``season``, ``x_woba``, ``x_era``, ``k_pct``, ``bb_pct``,
        ``gb_pct``, ``siera_like`` over the chosen season type's pitches only
        (see :func:`x_era`). Empty input, or input with no rows of that season
        type, returns a zero-row frame with this schema.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_era import mlb_pitch_era
            out = mlb_pitch_era(raw_pitches, 2024)
            print(out.select("pitcher", "x_era", "siera_like").head())

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches is not None and pitches.height > 0:
        pitches = filter_season_type(pitches, season_type)
    if pitches is None or pitches.height == 0:
        out = pl.DataFrame(schema=_COMBINED_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    xe = x_era(pitches, seasons, season_type=season_type)
    sr = siera_like(pitches, seasons, season_type=season_type)
    assert xe.schema["pitcher"] == sr.schema["pitcher"] and xe.schema["season"] == sr.schema["season"]
    # Join on season too, so a SIERA-only pitcher (no batted ball for xERA) keeps it.
    out = xe.join(sr, on=["pitcher", "season"], how="full", coalesce=True)
    out = out.select("pitcher", "season", "x_woba", "x_era", "k_pct", "bb_pct", "gb_pct", "siera_like")
    return out.to_pandas() if return_as_pandas else out
