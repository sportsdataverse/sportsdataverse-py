"""Repair ESPN's impossible ``statYardage`` in one game's football plays and drives (NM-0542).

ESPN's feed carries a few plays whose yardage no football play can gain or lose, and the number in ``statYardage``
is ESPN's own, not a misread text. College, 2004-2026 (3.3 million rows), six plays: 11131 on a 15-yard foul
(400937467, UConn 2017, which gave UConn 11,571 yards in one game), 561 (400547851), 1105 (401424416), -5114
(401012776), -134 (262660248) and -100 (401014978). NFL, 2002-2026 (1.16 million rows): a -999 sentinel on 25 plays
and -100 on 23, on real runs, touchdowns, declined fouls and kickoffs. Every yardage sum, first-down test and
success flag reads the field, and on some of the rows ESPN's end spot, distance and drive yards are wrong with it.

:func:`repair_stat_yardage` runs on the plays once they are in order, before any yardage or first-down column is
built. :func:`repair_drive_payload` then carries its answer into the ``drives`` a processed game returns.
"""

from __future__ import annotations

import polars as pl

__all__ = ["MAX_STAT_YARDAGE", "MIN_STAT_YARDAGE", "repair_drive_payload", "repair_stat_yardage"]

#: The widest yardage kept. The longest real values in the published seasons are 127 (CFB) and 120 (NFL), both
#: returns, and the smallest corrupt one above them is 561.
MAX_STAT_YARDAGE = 150
#: A play loses at most 99 yards: it starts no farther out than the 1 and a loss past the goal line is a safety.
MIN_STAT_YARDAGE = -99

_NEEDED = {
    "statYardage",
    "type.text",
    "period.number",
    "start.team.id",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "end.team.id",
    "end.yardsToEndzone",
}
#: Rows that are no snap of their own: a stoppage or an official's note repeats a play's state.
_ADMIN_RE = r"(?i)timeout|^end |end of |two-minute|official|coin toss"
#: Plays whose yardage is a kick's or a return's, so no spot of the offense's says anything about it.
_KICK_OR_RETURN_RE = r"(?i)kick|punt|field goal|onside|intercept"
_TRY_RE = r"(?i)extra point|two.point|2pt|conversion|blocked pat"
#: Rows whose start is not where the play before them ended: a free kick has a down (1, mostly) and its own spot, and a
#: field goal's is the kick's distance less 10 in NFL games of 2006 to 2013 (270916003: 28, from the 20). A punt's is.
_MOVED_START_RE = r"(?i)kickoff|onside|field goal"
#: The offense scored on the play itself, so it gained what was left. The next row is the try.
_OFFENSE_TD_RE = r"(?i)^(?:rushing|passing) touchdown$"
_END_TEXTS = ("downDistanceText", "shortDownDistanceText", "possessionText")
_END_FIELDS = ("yardsToEndzone", "yardLine", "down", "distance", *_END_TEXTS)
_DESCRIBED_YARDS_RE = r"-?\d+ yards?\b"


def repair_stat_yardage(plays: pl.DataFrame) -> pl.DataFrame:
    """Replace a ``statYardage`` no play can have with the yards the ball really moved.

    A play is repaired only when its ``statYardage`` is above :data:`MAX_STAT_YARDAGE` or below
    :data:`MIN_STAT_YARDAGE`; every other row keeps every value but its drive's totals.

    * Yardage: what was left to the goal line on a rushing or passing touchdown; else the start spot minus the spot of
      the same offense's next snap in the drive; else minus ESPN's end spot when that is on the field and in the same
      offense's frame; else null, never the impossible number. A kick or an interception is always null, since its
      yardage is the kick's or the return's, and so is a try. So is a play whose start spot is not on the field.
    * End state: the next snap's spot, down, distance and their text when there is one (ESPN's own end is off the field on
      400547851 and carries a distance of 1004 on 260108004). With no next snap, an end spot off the field, a distance
      over 99 and the text that quotes either are null.
    * Drive: ``drive.yards`` that summed the impossible number takes the sum of the drive's own snaps, and
      ``drive.description`` on such a play's drive says ``drive.yards``.

    Args:
        plays: One game's plays in game order, with ESPN's flattened column names.

    Returns:
        The frame with the same rows, columns and dtypes. A frame without the needed columns, or whose
        ``statYardage`` is not a number, is returned as it came.

    Example:
        Repair one game's ordered plays::

            from sportsdataverse.football.stat_yardage import repair_stat_yardage
            plays = repair_stat_yardage(plays)
    """
    if not _NEEDED <= set(plays.columns) or not plays.schema["statYardage"].is_numeric():
        return plays
    yards = pl.col("statYardage").cast(pl.Float64)
    bad = (~yards.is_between(MIN_STAT_YARDAGE, MAX_STAT_YARDAGE)).fill_null(False)
    if not plays.select(bad.any()).item():
        return plays

    kind = pl.col("type.text").cast(pl.String).fill_null("")
    period = pl.col("period.number").cast(pl.Int64, strict=False)
    half = pl.when(period <= 2).then(1).when(period <= 4).then(2).otherwise(period)
    drive = pl.col("drive.id").cast(pl.String) if "drive.id" in plays.columns else pl.lit("")
    team = pl.col("start.team.id").cast(pl.String)
    start = pl.col("start.yardsToEndzone").cast(pl.Float64, strict=False)
    start = pl.when(start.is_between(1, 99)).then(start)
    end = pl.col("end.yardsToEndzone").cast(pl.Float64, strict=False)
    attempt = kind.str.contains(_TRY_RE)
    kick = kind.str.contains(_KICK_OR_RETURN_RE) & ~attempt

    # a column with no value in the game is Null-typed and can hold none
    end_columns = [
        c for c in _END_FIELDS if f"start.{c}" in plays.columns and plays.schema.get(f"end.{c}", pl.Null) != pl.Null
    ]
    # the next row that is a play: a kickoff or a try stops the look-ahead, since it is no snap to measure to
    is_play = ~kind.str.contains(_ADMIN_RE)
    snap = pl.col("start.down").cast(pl.Int64, strict=False).is_between(1, 4) & ~attempt
    state = pl.struct(
        (snap & ~kind.str.contains(_MOVED_START_RE)).alias("snap"),
        team.alias("team"),
        half.alias("half"),
        drive.alias("drive"),
        pl.col("start.yardsToEndzone").cast(pl.Float64, strict=False).alias("spot"),
        *(pl.col(f"start.{c}").alias(c) for c in end_columns),
    )
    # shift leaves two chunks, and polars 2.0.0 panics on a second read of a two-chunk struct's fields: rechunk
    out = plays.with_columns(
        _bad=bad,
        _raw=yards,
        _next=pl.when(is_play).then(state).backward_fill().shift(-1),
    ).rechunk()
    following = pl.col("_next").struct
    scored = kind.str.contains(_OFFENSE_TD_RE)
    has_next = (
        following.field("snap")
        & (following.field("team") == team)
        & (following.field("half") == half)
        & (following.field("drive") == drive)
        & following.field("spot").is_between(1, 99)
        & ~kick
        & ~scored
    ).fill_null(False)
    own_end = (end.is_between(1, 99) & (pl.col("end.team.id").cast(pl.String) == team)).fill_null(False)
    gained = (
        pl.when(kick | attempt)
        .then(None)
        .when(scored)
        .then(start)
        .when(has_next)
        .then(start - following.field("spot"))
        .when(own_end)
        .then(start - end)
    )
    out = out.with_columns(
        pl.when(pl.col("_bad"))
        .then(gained)
        .otherwise(pl.col("statYardage"))
        .cast(plays.schema["statYardage"])
        .alias("statYardage"),
        *_repaired_end_state(plays, end_columns, has_next),
    )
    return _repair_drive_yards(out, own_snap=~kick & ~attempt & is_play).drop("_bad", "_raw", "_next")


def _repaired_end_state(plays: pl.DataFrame, end_columns: list[str], has_next: pl.Expr) -> list[pl.Expr]:
    """A repaired play's ``end.*`` columns: the next snap's when there is one, else null where ESPN's own cannot be."""
    end = pl.col("end.yardsToEndzone").cast(pl.Float64, strict=False)
    off_field = (~end.is_between(-1, 100)).fill_null(False)  # -1 is ESPN's own "missing"
    no_distance = pl.lit(False)
    if "distance" in end_columns:
        no_distance = (pl.col("end.distance").cast(pl.Float64, strict=False) > 99).fill_null(False)
    lost = {
        "yardsToEndzone": off_field,
        "yardLine": off_field,
        "distance": no_distance,
        **dict.fromkeys(_END_TEXTS, off_field | no_distance),
    }
    return [
        pl.when(pl.col("_bad") & has_next)
        .then(pl.col("_next").struct.field(c))
        .when(pl.col("_bad") & lost.get(c, pl.lit(False)))
        .then(None)
        .otherwise(pl.col(f"end.{c}"))
        .cast(plays.schema[f"end.{c}"])
        .alias(f"end.{c}")
        for c in end_columns
    ]


def _repair_drive_yards(plays: pl.DataFrame, own_snap: pl.Expr) -> pl.DataFrame:
    """``drive.yards`` and ``drive.description`` on a drive that holds a repaired play.

    ESPN takes some of these drives' yards from the spots, and those are right (400937467's drive is 33 yards beside
    its 11131-yard play). A drive summed the number when its total is nearer the sum with it than the sum without. A
    kick is never in the sum. The description can carry the number where ``drive.yards`` does not (281019019: 17 and
    "-76 yards").
    """
    if not {"drive.id", "drive.yards"} <= set(plays.columns) or not plays.schema["drive.yards"].is_numeric():
        return plays
    drive_yards = pl.col("drive.yards").cast(pl.Float64)
    excess = pl.col("_raw") - pl.col("statYardage").fill_null(0)
    excess = excess.filter(pl.col("_bad") & own_snap).sum().over("drive.id")
    offense = pl.col("start.team.id").filter(own_snap).first().over("drive.id")
    net = pl.col("statYardage").filter(own_snap & (pl.col("start.team.id") == offense)).sum().over("drive.id")
    summed = ((drive_yards - net - excess).abs() < (drive_yards - net).abs()).fill_null(False)
    out = plays.with_columns(
        pl.when(summed)
        .then(net)
        .otherwise(pl.col("drive.yards"))
        .cast(plays.schema["drive.yards"])
        .alias("drive.yards")
    )
    if plays.schema.get("drive.description") != pl.String:
        return out
    text = pl.col("drive.description")
    total = pl.col("drive.yards").cast(pl.Int64)
    said = pl.format("{} {}", total, pl.when(total.abs() == 1).then(pl.lit("yard")).otherwise(pl.lit("yards")))
    wrong = pl.col("_bad").any().over("drive.id") & pl.col("drive.yards").is_not_null()
    return out.with_columns(pl.when(wrong).then(text.str.replace(_DESCRIBED_YARDS_RE, said)).otherwise(text))


def repair_drive_payload(drives: dict, plays: pl.DataFrame) -> dict:
    """ESPN's ``drives`` with the drives that hold an impossible play given the repaired frame's values.

    Args:
        drives: The summary's ``drives``: ``previous``, a list of drives, and ``current``, one drive, both optional.
        plays: The same game's plays after :func:`repair_stat_yardage`.

    Returns:
        ``drives`` itself when no play is out of range. Otherwise a new dict in which such a drive's ``yards`` and
        ``description``, and such a play's ``statYardage`` and end spot, down and distance, are the frame's. The
        input is never changed. A play the frame dropped has a null ``statYardage``.

    Example:
        Repair a summary's drives beside its plays::

            from sportsdataverse.football.stat_yardage import repair_drive_payload
            summary["drives"] = repair_drive_payload(summary["drives"], plays)
    """
    if not isinstance(drives, dict) or not {"id", "statYardage"} <= set(plays.columns):
        return drives

    def impossible(play: dict) -> bool:
        yards = play.get("statYardage")
        return isinstance(yards, (int, float)) and not MIN_STAT_YARDAGE <= yards <= MAX_STAT_YARDAGE

    def has_one(drive: object) -> bool:
        return isinstance(drive, dict) and any(impossible(p) for p in drive.get("plays") or [])

    previous = drives.get("previous") or []
    if not has_one(drives.get("current")) and not any(has_one(d) for d in previous):
        return drives
    columns = ("statYardage", "drive.yards", "drive.description", *(f"end.{c}" for c in _END_FIELDS))
    kept = plays.select(pl.col("id").cast(pl.String), *(c for c in columns if c in plays.columns))
    rows = {row["id"]: row for row in kept.iter_rows(named=True)}

    def fixed_play(play: dict) -> dict:
        if not impossible(play):
            return play
        row = rows.get(str(play.get("id")), {})
        end = play.get("end")
        if isinstance(end, dict):
            end = {k: row.get(f"end.{k}", v) if k in _END_FIELDS else v for k, v in end.items()}
        return {**play, "statYardage": row.get("statYardage"), **({"end": end} if "end" in play else {})}

    def fixed_drive(drive: dict) -> dict:
        if not has_one(drive):
            return drive
        row: dict = next((rows[str(p.get("id"))] for p in drive["plays"] if str(p.get("id")) in rows), {})
        total = {k: row.get(f"drive.{k}", drive[k]) for k in ("yards", "description") if k in drive}
        return {**drive, **total, "plays": [fixed_play(p) for p in drive["plays"]]}

    out = {**drives}
    if previous:
        out["previous"] = [fixed_drive(d) for d in previous]
    if has_one(drives.get("current")):
        out["current"] = fixed_drive(drives["current"])
    return out
