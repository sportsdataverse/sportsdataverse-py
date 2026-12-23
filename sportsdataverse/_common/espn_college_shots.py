"""What an ESPN college shot was worth: the point value of every field-goal attempt, made or missed.

The ESPN shot releases (``espn_mens_college_basketball_shots``, ``espn_womens_college_basketball_shots``) changed
what ``score_value`` means in 2014:

* **Through 2013** it is the points scored, so every miss is 0. Keeping ``score_value`` 2 and 3 keeps the makes
  only: every shooter goes 100% and every attempt share is a share of makes. The play type names the three there
  (``"Three Point Jump Shot"``), on makes and misses alike.
* **From 2014** it is what the shot was worth, made or missed, and from partway through 2019-20 the play type no
  longer names the three. Some ``"JumpShot"`` rows from 2023 to 2025 still carry 0 or 1 (a few dozen in 2023, a few
  thousand a season after that): they could be a two or a three, so they have no value here. So have a few dozen ``"Not Available"``
  misses a season from 2019 to 2023.

No release covers men's 2003-04 or 2004-05 (seasons 2004 and 2005).
"""

from __future__ import annotations

from typing import Final

import polars as pl

__all__ = ["POINTS_SCORED_THROUGH", "college_shot_value"]

#: The last season whose ``score_value`` is the points scored, 0 on every miss.
POINTS_SCORED_THROUGH: Final[int] = 2013

#: Field-goal play types of those seasons. ``Block Shot`` is a defensive play and is not among them.
_FIELD_GOAL: Final[str] = r"(?i)jump ?shot|lay ?up|dunk|tip ?shot|three point"
_THREE: Final[str] = r"(?i)three point"
_FREE_THROW: Final[str] = r"(?i)free\s*throw"


def college_shot_value() -> pl.Expr:
    """Points an ESPN college field-goal attempt was worth, from ``season``, ``type_text`` and ``score_value``.

    Returns:
        An Int32 expression: 2 or 3 on a field-goal attempt, made or missed; null on a free throw, on a play that
        is no shot and on an attempt whose value ESPN did not record.

    Example:
        Quick start::

            from sportsdataverse._common.espn_college_shots import college_shot_value
            from sportsdataverse.mbb import load_mbb_shots

            shots = load_mbb_shots([2010]).with_columns(college_shot_value().alias("value"))
            shots.filter(pl.col("value") == 3)["scoring_play"].mean()  # 0.34, not 1.00
    """
    kind = pl.col("type_text").fill_null("")
    value = pl.col("score_value").cast(pl.Int32)
    by_type = pl.when(kind.str.contains(_THREE) | (value == 3)).then(3).otherwise(2)
    return (
        pl.when(kind.str.contains(_FREE_THROW))
        .then(None)
        .when(pl.col("season").cast(pl.Int64) <= POINTS_SCORED_THROUGH)
        .then(pl.when(kind.str.contains(_FIELD_GOAL)).then(by_type))
        .when(value.is_in([2, 3]))
        .then(value)
        .cast(pl.Int32)
    )
