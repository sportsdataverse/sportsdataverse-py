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

**The (0, 0) placeholder.** The stats.nba.com / stats.wnba.com play-by-play files a shot whose location was not
recorded at ``x_legacy = y_legacy = 0`` with ``shot_distance`` 0: 22% to 36% of a season's attempts in the NBA through
2009-10 and 19% to 30% in the WNBA through 2010, and not one in 2010-11 / 2011 to 2016-17 / 2017. By their shot type
95% to 99.8% of a season's were dunks, layups and tip-ins, where the distance is about right and the exact spot is not;
the rest are jumpers, hooks and threes that were never at the rim. :func:`is_placeholder` marks them all and :func:`is_unlocated` the second kind,
to which :func:`shot_distance_ft` and :func:`rim_distance_ft` give no distance. Both read the season from the stats
``game_id``, so a frame without that column (or with ESPN game ids) is unchanged.

The oracle-parity ports (bigballR's ``RIM_TYPES``, cbb-explorer's rim parse) keep their own rules.
"""

from __future__ import annotations

from collections.abc import Collection
from typing import Final

import polars as pl

__all__ = [
    "RIM_FT",
    "is_placeholder",
    "is_rim",
    "is_unlocated",
    "legacy_distance_ft",
    "rim_distance_ft",
    "shot_distance_ft",
]

#: The rim's radius in feet: the restricted-area arc, measured from the center of the basket.
RIM_FT: Final[float] = 4.0
#: Shot types at the rim when the shot has no location (case folded; a hook needs the paint too).
_RIM_TYPE: Final[str] = r"(?i)dunk|lay[ -]?up|tip|finger ?roll"
_HOOK: Final[str] = r"(?i)hook"
#: Ten-digit stats game ids of the seasons with (0, 0) placeholders: league (2), season type (1), then the two-digit
#: season, which is the START year in the NBA (``00``, 1996-97 to 2009-10) and the calendar year in the WNBA (``10``,
#: 1997 to 2010). The G League (``20``) has not been measured, so it is not listed.
_PLACEHOLDER_GAME: Final[str] = r"^(?:00\d(?:9[6-9]|0\d)|10\d(?:9[7-9]|0\d|10))"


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


def stats_season_type(columns: Collection[str]) -> pl.Expr:
    """The season type of a stats.nba.com / stats.wnba.com row as text (``"2"`` regular season, ``"4"`` playoffs).

    Args:
        columns: The frame's columns. ``season_type_id`` is read when the file has it (the WNBA shot files do not);
            otherwise the third digit of ``game_id`` says the same.

    Returns:
        A Utf8 expression.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import stats_season_type
            shots.filter(stats_season_type(shots.columns) == "2")
    """
    if "season_type_id" in columns:
        return pl.col("season_type_id").cast(pl.Utf8)
    return pl.col("game_id").cast(pl.Utf8).str.zfill(10).str.slice(2, 1)


def is_placeholder(columns: Collection[str] = ("game_id", "x_legacy", "y_legacy")) -> pl.Expr:
    """Whether an attempt sits at the feed's (0, 0) "location not recorded" spot, in a season that used it.

    From 2010-11 on (0, 0) is a real spot, so the season decides; it is read from the stats.nba.com /
    stats.wnba.com ``game_id`` (text or a number that lost its leading zeros).

    Args:
        columns: The frame's columns: without ``game_id``, ``x_legacy`` and ``y_legacy`` nothing is marked.

    Returns:
        A Boolean expression, never null.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import is_placeholder
            shots.filter(is_placeholder(shots.columns) == False)
    """
    if not {"game_id", "x_legacy", "y_legacy"} <= set(columns):
        return pl.lit(False)
    era = pl.col("game_id").cast(pl.Utf8).str.zfill(10).str.contains(_PLACEHOLDER_GAME)
    return ((pl.col("x_legacy") == 0) & (pl.col("y_legacy") == 0) & era).fill_null(False)


def is_unlocated(columns: Collection[str]) -> pl.Expr:
    """Whether an attempt is a (0, 0) placeholder that its shot type does not put at the rim.

    Args:
        columns: The frame's columns. Without ``game_id`` the season is unknown and nothing is marked
            (:func:`is_placeholder`). ``sub_type`` says what the shot was and ``shot_value`` that a three is no rim
            shot. Without ``sub_type`` only the threes can be told apart: the rest stay at the rim, as at least 95%
            of them are.

    Returns:
        A Boolean expression, never null.

    Example:
        Quick start::

            from sportsdataverse._common.shot_rim import is_unlocated
            shots.select(is_unlocated(shots.columns).sum())
    """
    away = pl.lit(False)
    if "sub_type" in columns:
        away = away | pl.col("sub_type").cast(pl.Utf8).str.contains(_RIM_TYPE).fill_null(False).not_()
    if "shot_value" in columns:
        away = away | (pl.col("shot_value").cast(pl.Float64) == 3).fill_null(False)
    return is_placeholder(columns) & away


def shot_distance_ft(columns: Collection[str] = ("x_legacy", "y_legacy", "shot_distance")) -> pl.Expr:
    """A shot's distance in feet: exact from ``x_legacy`` / ``y_legacy``, else the feed's whole-foot ``shot_distance``.

    The whole-foot column rounds (a shot 3.6 ft out reads 4), so it serves only where a coordinate is missing.

    Args:
        columns: The frame's columns: a source the frame lacks is skipped. With ``game_id`` among them, an attempt
            :func:`is_unlocated` marks has no distance (pass ``sub_type`` too); a placeholder at the rim keeps 0.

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
    if not sources:
        return pl.lit(None, dtype=pl.Float64)
    return pl.when(is_unlocated(columns).not_()).then(pl.coalesce(sources))


def rim_distance_ft(columns: Collection[str] = ("x_legacy", "y_legacy", "shot_distance")) -> pl.Expr:
    """The distance the rim cut reads: the whole-foot ``shot_distance`` where it settles it, else the coordinates.

    A whole-foot 3 or under is under 3.5 ft and a 5 or over at least 4.5 ft, whatever the coordinates say (an
    ESPN grid point can sit 0.7 ft off, a bad feed coordinate further); a 4 (3.5-4.4 ft) or a missing value leaves
    the cut to :func:`shot_distance_ft`.

    Args:
        columns: The frame's columns: a source the frame lacks is skipped. An attempt :func:`is_unlocated` marks has
            no distance, as in :func:`shot_distance_ft`.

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
    settled = ((whole <= 3) | (whole >= 5)) & is_unlocated(columns).not_()
    return pl.when(settled).then(whole).otherwise(located)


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
            by_type = by_type | (text.str.contains(_HOOK) & (paint == True))
    return pl.when(distance.is_not_null()).then(distance < RIM_FT).otherwise(by_type.fill_null(False))
