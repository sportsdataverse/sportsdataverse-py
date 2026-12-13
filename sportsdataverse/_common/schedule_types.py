"""ESPN basketball schedule fixes the NBA and WNBA schedule loaders apply (their ``post_hook``)."""

from __future__ import annotations

import polars as pl

# The regular-season (season_type 2) exhibitions the espn_nba_schedules / espn_wnba_schedules releases type
# STD (type_id 1) rather than ALLSTAR (4): every season_type 2 game with an All-Star, USA / World or EAST /
# WEST side, NBA 1994-2027 and WNBA 1997-2026, checked against the release rows 2026-12-13. Every other
# All-Star game of those seasons is already ALLSTAR.
#: Game id -> what it is, for the pro schedule's STD-typed exhibitions (retyped ALLSTAR on load).
STD_TYPED_EXHIBITIONS: dict[int, str] = {
    400436572: "NBA 2013 All-Star Game",
    400517994: "NBA 2014 All-Star Game",
    400606285: "NBA 2015 All-Star Game",
    400829482: "NBA 2016 All-Star Game",
    400935635: "NBA 2017 All-Star Game",
    401018033: "NBA 2018 Rising Stars (USA v World)",
    401098037: "NBA 2019 All-Star Game",
    401098038: "NBA 2019 Rising Stars (USA v World)",
    401197814: "NBA 2020 Rising Stars (USA v World)",
    210716098: "WNBA 2001 All-Star Game",
    220715098: "WNBA 2002 All-Star Game",
}


def _retype_exhibitions(schedule: pl.DataFrame) -> pl.DataFrame:
    """Type the schedule's STD-typed exhibitions (:data:`STD_TYPED_EXHIBITIONS`) ALLSTAR.

    Args:
        schedule: ``load_{nba,wnba}_schedule`` rows (may be empty); ``id``, ``season_type``,
            ``type_abbreviation`` and ``type_id`` are used where present.

    Returns:
        The same rows and columns, with ``type_abbreviation`` ``ALLSTAR`` and ``type_id`` 4 on a
        ``season_type`` 2 row whose ``id`` is one of them.
    """
    if not {"id", "season_type", "type_abbreviation"} <= set(schedule.columns):
        return schedule
    hit = (pl.col("season_type") == 2) & pl.col("id").cast(pl.Int64, strict=False).is_in(list(STD_TYPED_EXHIBITIONS))
    fix = [pl.when(hit).then(pl.lit("ALLSTAR")).otherwise(pl.col("type_abbreviation")).alias("type_abbreviation")]
    if "type_id" in schedule.columns:
        dtype = schedule.schema["type_id"]
        fix.append(pl.when(hit).then(pl.lit(4, dtype=dtype)).otherwise(pl.col("type_id")).alias("type_id"))
    return schedule.with_columns(fix)
