"""One "at the rim" for the basketball metrics: under 4 ft from the basket, by shot type where there is no location.

The rule every in-house metric shares (lineup seasons, shot zones, game splits, game expected):

* a shot with a location is at the rim when its exact distance from the basket is under :data:`RIM_FT` (4.0 ft, the
  restricted-area arc). The NBA's whole-foot ``shot_distance`` rounds 3.5-3.9 ft up to 4, so the distance comes from
  the coordinates (:func:`legacy_distance_ft`) where they exist;
* a shot with no location is at the rim when its type is a dunk, a layup or a tip-in, or a hook in the paint;
* a shot with neither is not at the rim (a missing distance is never a rim shot by itself).

The oracle-parity ports (bigballR's ``RIM_TYPES``, cbb-explorer's rim parse) keep their own rules.
"""

from __future__ import annotations

from typing import Final

import polars as pl

__all__ = ["RIM_FT", "is_rim", "legacy_distance_ft"]

#: The rim's radius in feet: the restricted-area arc, measured from the center of the basket.
RIM_FT: Final[float] = 4.0
#: Shot types at the rim when the shot has no location (case folded; a hook needs the paint too).
_RIM_TYPE: Final[str] = r"(?i)dunk|lay[ -]?up|tip"
_HOOK: Final[str] = r"(?i)hook"


def legacy_distance_ft(x: str = "x_legacy", y: str = "y_legacy") -> pl.Expr:
    """The exact distance in feet from the basket of a shot charted in tenths of a foot (null without a location)."""
    return (pl.col(x).cast(pl.Float64) ** 2 + pl.col(y).cast(pl.Float64) ** 2).sqrt() / 10.0


def is_rim(distance: pl.Expr, shot_type: pl.Expr | None = None, paint: pl.Expr | None = None) -> pl.Expr:
    """Whether a shot is at the rim: by ``distance`` (feet) where it has one, else by ``shot_type`` (and ``paint``).

    Args:
        distance: The shot's distance from the basket in feet, null without a location.
        shot_type: The shot's type text (``"Driving Layup Shot"``, ``"Dunk"``, ``"Tip In"``); without it, a shot with
            no location is not at the rim.
        paint: Whether the shot was in the paint; a hook with no location is at the rim only with it.

    Returns:
        A Boolean expression, never null.
    """
    by_type = pl.lit(False)
    if shot_type is not None:
        by_type = shot_type.str.contains(_RIM_TYPE)
        if paint is not None:
            by_type = by_type | (shot_type.str.contains(_HOOK) & (paint == True))  # noqa: E712
    return pl.when(distance.is_not_null()).then(distance < RIM_FT).otherwise(by_type.fill_null(False))
