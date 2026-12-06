"""One "at the rim" for the basketball metrics: under 4 ft from the basket, by shot type where there is no location.

The rule the in-house metrics share: :func:`is_rim` on :func:`rim_distance_ft` decides the NBA / WNBA lineup seasons'
rim and :func:`~sportsdataverse.nba.nba_shot_zones.add_shot_zones`' restricted area; the CTG play context and the game
splits cut at the same :data:`RIM_FT` on the coordinates' distance:

* a shot with a distance is at the rim when it is under :data:`RIM_FT` (4.0 ft, the restricted-area arc). The feed's
  whole-foot ``shot_distance`` settles that where it reads 3 or under (under 3.5 ft) or 5 or over; where it reads 4
  (3.5-4.4 ft) or is missing, the coordinates decide (:func:`legacy_distance_ft`: tenths of a foot in the
  stats.nba.com feed, whole feet in the ESPN frames, whose grid alone can be 0.7 ft off);
* a shot with no location is at the rim when its type is a dunk, a layup or a tip-in, or a hook in the paint;
* a shot with neither is not at the rim (a missing distance is never a rim shot by itself).

The oracle-parity ports (bigballR's ``RIM_TYPES``, cbb-explorer's rim parse) keep their own rules.
"""

from __future__ import annotations

from collections.abc import Collection
from typing import Final

import polars as pl

__all__ = ["RIM_FT", "is_rim", "legacy_distance_ft", "rim_distance_ft", "shot_distance_ft"]

#: The rim's radius in feet: the restricted-area arc, measured from the center of the basket.
RIM_FT: Final[float] = 4.0
#: Shot types at the rim when the shot has no location (case folded; a hook needs the paint too).
_RIM_TYPE: Final[str] = r"(?i)dunk|lay[ -]?up|tip|finger ?roll"
_HOOK: Final[str] = r"(?i)hook"


def legacy_distance_ft(x: str = "x_legacy", y: str = "y_legacy") -> pl.Expr:
    """The distance in feet from the basket of a shot charted in tenths of a foot from it.

    Args:
        x: The column of the shot's sideways offset from the basket, in tenths of a foot.
        y: The column of its offset along the court, in tenths of a foot.

    Returns:
        A Float64 expression, null when either coordinate is null (or NaN).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse._common.shot_rim import legacy_distance_ft
            pl.DataFrame({"x_legacy": [30], "y_legacy": [40]}).select(legacy_distance_ft())  # 5.0
    """
    return ((pl.col(x).cast(pl.Float64) ** 2 + pl.col(y).cast(pl.Float64) ** 2).sqrt() / 10.0).fill_nan(None)


def shot_distance_ft(columns: Collection[str] = ("x_legacy", "y_legacy", "shot_distance")) -> pl.Expr:
    """A shot's distance in feet: exact from ``x_legacy`` / ``y_legacy``, else the feed's whole-foot ``shot_distance``.

    The whole-foot column rounds (a shot 3.6 ft out reads 4), so it serves only where a coordinate is missing.

    Args:
        columns: The frame's columns: a source the frame lacks is skipped.

    Returns:
        A Float64 expression, null with neither source.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import is_rim, shot_distance_ft
            pbp.select(is_rim(shot_distance_ft(pbp.columns), pl.col("sub_type")))
    """
    sources = []
    if {"x_legacy", "y_legacy"} <= set(columns):
        sources.append(legacy_distance_ft())
    if "shot_distance" in columns:
        sources.append(pl.col("shot_distance").cast(pl.Float64))
    return pl.coalesce(sources) if sources else pl.lit(None, dtype=pl.Float64)


def rim_distance_ft(columns: Collection[str] = ("x_legacy", "y_legacy", "shot_distance")) -> pl.Expr:
    """The distance the rim cut reads: the whole-foot ``shot_distance`` where it settles it, else the coordinates.

    A whole-foot 3 or under is under 3.5 ft and a 5 or over at least 4.5 ft, whatever the coordinates say (an
    ESPN grid point can sit 0.7 ft off, a bad feed coordinate further); a 4 (3.5-4.4 ft) or a missing value leaves
    the cut to :func:`shot_distance_ft`.

    Args:
        columns: The frame's columns: a source the frame lacks is skipped.

    Returns:
        A Float64 expression for :func:`is_rim`, null with no source.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import is_rim, rim_distance_ft
            pbp.with_columns(is_rim(rim_distance_ft(pbp.columns), pl.col("sub_type")).alias("at_rim"))
    """
    located = shot_distance_ft(columns)
    if "shot_distance" not in columns:
        return located
    whole = pl.col("shot_distance").cast(pl.Float64)
    return pl.when((whole <= 3) | (whole >= 5)).then(whole).otherwise(located)


def is_rim(distance: pl.Expr, shot_type: pl.Expr | None = None, paint: pl.Expr | None = None) -> pl.Expr:
    """Whether a shot is at the rim: by ``distance`` (feet) where it has one, else by ``shot_type`` (and ``paint``).

    Args:
        distance: The shot's distance from the basket in feet, null without a location.
        shot_type: The shot's type text (``"Driving Layup Shot"``, ``"Dunk"``, ``"Tip In"``); without it, a shot with
            no location is not at the rim.
        paint: Whether the shot was in the paint; a hook with no location is at the rim only with it.

    Returns:
        A Boolean expression, never null.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import is_rim, rim_distance_ft
            pbp.with_columns(is_rim(rim_distance_ft(pbp.columns), pl.col("sub_type")).alias("at_rim"))
    """
    by_type = pl.lit(False)
    if shot_type is not None:
        text = shot_type.cast(pl.Utf8)
        by_type = text.str.contains(_RIM_TYPE)
        if paint is not None:
            by_type = by_type | (text.str.contains(_HOOK) & (paint == True))  # noqa: E712
    return pl.when(distance.is_not_null()).then(distance < RIM_FT).otherwise(by_type.fill_null(False))
