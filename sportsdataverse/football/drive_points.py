"""A drive's points for each offense in it, scored from the drive's plays (CFB and NFL).

One rule for ``football.tendencies``, ``football.usage_box`` and cfbfastR-cfb-data's ``team_summaries``
(owner decision 2026-12-16: "Score every drive from its plays", as nflfastR and cfbfastR do). An
offense's points on a drive id are 7 when it scored a touchdown on its own play in that drive (a
rushing, passing or kickoff-return touchdown, its own fumble recovered in the end zone, or a muffed punt
its punt team recovered there), else 3 when it made a field goal, else 0. A defensive or return touchdown (pick-six, fumble return, punt or blocked
kick return) is the other team's and scores 0 for everyone here: these columns count the points an
offense scored. ESPN's ``drive.result`` label is read only when the frame carries no scoring flags.

The reference rules: nflfastR's ``fixed_drive_result`` (``R/helper_add_fixed_drives.R`` ``play_result``)
is "Touchdown" only when ``td_team`` is the drive's team, "Opp touchdown" otherwise, and "Field goal" on
a made kick; cfbfastR's ``new_drive_pts`` (``R/pbp_clean_drive_dat.R``) scores by play type, "Rushing" /
"Passing Touchdown" and "Fumble Recovery (Own) Touchdown" 7, "Field Goal Good" 3, a return touchdown -7
(0 here, see above). Scoring from plays also settles ESPN's drive-header mistakes: a "TD" label on a
pick-six, a field goal labeled "END OF HALF", and drive ids ESPN merged across a change of possession,
where the label credited every offense in the id with the scoring segment's result.
"""

from __future__ import annotations

import polars as pl

__all__ = ["DRIVE_RESULT_POINTS", "with_drive_points"]

#: Offensive points by ESPN ``drive.result``, the fallback for a frame without scoring flags. CFB
#: 2004-2013 and NFL 2002-2005 spell the outcome out ("RUSHING TD", "FG GOOD", "MADE FG", ...); a
#: trailing " TD TD" is a drive id ESPN merged across a change of possession. Return TDs ("INT TD",
#: "PUNT RETURN TD", ...) are the other team's points: 0.
DRIVE_RESULT_POINTS: dict[str, float] = {
    "TD": 7.0,
    "RUSHING TD": 7.0,
    "PASSING TD": 7.0,
    "RUSHING TD TD": 7.0,
    "PASSING TD TD": 7.0,
    "RUSH TD": 7.0,  # NFL 2005
    "PASSRECEPTION TD": 7.0,  # NFL 2005
    "LATERAL TD": 7.0,  # NFL 2002-2003
    "FG": 3.0,
    "FG GOOD": 3.0,
    "MADE FG": 3.0,
    "FIELDGOAL MADE FG": 3.0,  # NFL 2005
}

#: the play flags the rule needs, beside ``td_play`` (else ``touchdown``); without them the label scores
_FLAGS = ("offense_score_play", "fg_made")


def with_drive_points(
    plays: pl.DataFrame,
    *,
    drive: str = "drive.id",
    team: str = "pos_team",
    out: str = "drive_pts",
) -> pl.DataFrame:
    """Add ``out``: the points the row's offense (``team``) scored on its drive id (``drive``).

    Run it on EVERY play of the game, before any scrimmage filter: field goals and kickoff returns
    are special-teams rows. It reads the release's ``td_play`` (else ``touchdown``),
    ``offense_score_play`` and ``fg_made``. A touchdown on a "Fumble Recovery (Own)" play is the
    offense's whatever the flags say: the releases flag 10 CFB and 3 NFL such plays as defensive and
    leave 42 NFL ones unflagged. A field goal on a ``penalty_no_play`` row was nullified and scores
    nothing. Without ``offense_score_play`` and ``fg_made`` the ``drive.result``
    label scores (:data:`DRIVE_RESULT_POINTS`).

    Args:
        plays: plays with ``drive`` and ``team`` (``game_id`` too when present).
        drive: the drive id column.
        team: the offense column the points belong to.
        out: the output column (Float64).

    Returns:
        ``plays`` with ``out``; 0.0 for a row without a drive id.

    See Also:
        nflfastR ``fixed_drive_result`` (``R/helper_add_fixed_drives.R``) and cfbfastR ``new_drive_pts``
        (``R/pbp_clean_drive_dat.R``), which also score a drive from its plays.

    Example:
        Points per drive for each offense::

            import polars as pl
            from sportsdataverse.football.drive_points import with_drive_points
            d = with_drive_points(pbp).group_by("pos_team", "drive.id").agg(pl.col("drive_pts").first())
    """
    have = set(plays.columns)
    label = pl.col("drive.result").cast(pl.Utf8) if "drive.result" in have else pl.lit(None, dtype=pl.Utf8)
    from_label = label.replace_strict(DRIVE_RESULT_POINTS, default=0.0, return_dtype=pl.Float64).fill_null(0.0)
    if drive not in have or team not in have:
        return plays.with_columns(from_label.alias(out))
    if not set(_FLAGS) <= have or not have & {"td_play", "touchdown"}:
        return plays.with_columns(pl.when(pl.col(drive).is_null()).then(0.0).otherwise(from_label).alias(out))

    def flag(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Boolean, strict=False).fill_null(False) if c in have else pl.lit(False)

    td = flag("td_play") if "td_play" in have else flag("touchdown")
    ptype = next((c for c in ("type.text", "play_type") if c in have), None)
    kind = (pl.col(ptype) if ptype else pl.lit(None)).cast(pl.Utf8).fill_null("")
    own = kind.str.contains("(Own)", literal=True)
    by_team = [*(c for c in ("game_id", drive) if c in have), team]
    # a blocked kick run back for a touchdown can be typed "Field Goal Good" with the kicking team
    # flagged as the scorer (10 CFB plays): nobody on offense scored
    off_td = (td & (kind != "Field Goal Good") & (flag("offense_score_play") | own)).any().over(by_team)
    # a nullified kick keeps fg_made (90 NFL plays). Not so for touchdowns: the 4 TD rows flagged
    # penalty_no_play all stood (replay reversals, a foul after the score).
    fg = (flag("fg_made") & ~td & ~flag("penalty_no_play")).any().over(by_team)
    return plays.with_columns(
        pl.when(pl.col(drive).is_null()).then(0.0).when(off_td).then(7.0).when(fg).then(3.0).otherwise(0.0).alias(out)
    )
