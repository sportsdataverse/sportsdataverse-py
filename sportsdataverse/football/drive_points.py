"""A drive's points for each offense in it, scored from the drive's plays (CFB and NFL).

One rule for ``football.tendencies``, ``football.usage_box`` and cfbfastR-cfb-data's ``team_summaries``
(owner decision 2026-12-16: "Score every drive from its plays", as nflfastR and cfbfastR do). An
offense's points on a drive id are 7 when it scored a touchdown on its own play in that drive (a
rushing, passing or kickoff-return touchdown, its own fumble recovered in the end zone, or a muffed punt
its punt team recovered there), else 3 when it made a field goal, else 0. A defensive or return touchdown (pick-six, fumble return, punt or blocked
kick return) is the other team's and scores 0 for everyone here: these columns count the points an
offense scored. The scoreboard settles a flag that is wrong, and ESPN's ``drive.result`` label is read only where the
scoreboard confirms it (the scoring row is missing from the feed) or the frame carries no scoring flags.

The reference rules: nflfastR's ``fixed_drive_result`` (``R/helper_add_fixed_drives.R`` ``play_result``)
is "Touchdown" only when ``td_team`` is the drive's team, "Opp touchdown" otherwise, and "Field goal" on
a made kick; cfbfastR's ``new_drive_pts`` (``R/pbp_clean_drive_dat.R``) scores by play type, "Rushing" /
"Passing Touchdown" and "Fumble Recovery (Own) Touchdown" 7, "Field Goal Good" 3, a return touchdown -7
(0 here, see above). Scoring from plays also settles ESPN's drive-header mistakes: a "TD" label on a
pick-six, a field goal labeled "END OF HALF", and drive ids ESPN merged across a change of possession,
where the label credited every offense in the id with the scoring segment's result.
"""

from __future__ import annotations

import logging
import warnings

import polars as pl

__all__ = ["DRIVE_RESULT_POINTS", "with_drive_points"]

logger = logging.getLogger(__name__)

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
#: the columns the scoreboard check needs, beside a home and an offense team id
_BOARD = ("game_id", "end.homeScore", "end.awayScore")
#: where the ids sit: the release, then cfbfastR-cfb-data's renamed frame / the processor's ``final.json``
_HOME_ID = ("homeTeamId", "home_id")
_OFFENSE_ID = ("pos_team_id", "start.pos_team.id")
#: every column the rule reads where the frame has it, beside the drive and team ones
_READS = (
    *_FLAGS,
    *_BOARD,
    *_HOME_ID,
    *_OFFENSE_ID,
    "td_play",
    "touchdown",
    "scoringPlay",
    "penalty_no_play",
    "type.text",
    "play_type",
    "drive.result",
)


def _with_home_offense(plays: pl.DataFrame, drive: str) -> pl.DataFrame:
    """Add ``_home``: the row's offense is the home team. Null, with a warning, when the scoreboard can't be read."""
    have = set(plays.columns)
    home = next((c for c in _HOME_ID if c in have), None)
    offense = next((c for c in _OFFENSE_ID if c in have), None)
    if not {*_BOARD, drive} <= have or home is None or offense is None:
        # a log line, not a warning: small frames without a scoreboard are common and still score from the flags
        logger.warning("drive points: no scoreboard or team id columns, so the play flags are not checked")
        return plays.with_columns(_home=pl.lit(None, dtype=pl.Boolean))
    # both as integers: the same id is text, integer or float depending on the frame
    ids = [pl.col(c).cast(pl.Float64, strict=False).cast(pl.Int64, strict=False) for c in (offense, home)]
    return plays.with_columns(_home=ids[0] == ids[1])


def _with_board_moves(plays: pl.DataFrame, drive: str, made: pl.Expr) -> pl.DataFrame:
    """Add what the scoreboard says about the row's drive id, for a frame with ``_home``.

    ``_ours`` / ``_theirs`` are the points it adds for the row's offense / defense, from the row before the
    drive to the second row after it: ESPN often posts a score late, on the kickoff or the play after it.
    ``_theirs_new`` counts only defense points above its highest earlier score, as the board can dip and recover.
    ``_claimed`` is true when a play of the same offense that scored (``made``) sits within three rows of the
    drive, so the points belong to that play. All null without a scoreboard.
    """
    if plays["_home"].null_count() == plays.height:
        none = pl.lit(None, dtype=pl.Float64)
        return plays.with_columns(_ours=none, _theirs=none, _theirs_new=none, _claimed=pl.lit(None, dtype=pl.Boolean))
    score = {"h": pl.col("end.homeScore"), "a": pl.col("end.awayScore")}
    score = {k: v.cast(pl.Float64, strict=False) for k, v in score.items()}
    by = {"h": made & pl.col("_home"), "a": made & ~pl.col("_home")}
    near = [n for n in range(-3, 4) if n]
    # in steps: a window over the game cannot sit inside a window over the drive
    df = plays.with_columns(
        *(v.shift(1).over("game_id").fill_null(0.0).alias(f"_{k}_before") for k, v in score.items()),
        *(v.cum_max().shift(1).over("game_id").fill_null(0.0).alias(f"_{k}_high") for k, v in score.items()),
        *(
            pl.max_horizontal(v, *(v.shift(-n).over("game_id") for n in (1, 2))).alias(f"_{k}_after")
            for k, v in score.items()
        ),
        *(v.fill_null(False).alias(f"_{k}_made") for k, v in by.items()),
    ).with_columns(
        pl.any_horizontal(pl.col(f"_{k}_made").shift(n).over("game_id").fill_null(False) for n in near).alias(
            f"_{k}_near"
        )
        for k in score
    )
    df = df.with_columns(
        *(
            (pl.col(f"_{k}_after").max() - pl.col(f"_{k}_before").first()).over("game_id", drive).alias(f"_{k}")
            for k in score
        ),
        *(
            (pl.col(f"_{k}_after").max() - pl.col(f"_{k}_high").first()).over("game_id", drive).alias(f"_{k}_new")
            for k in score
        ),
        *(pl.col(f"_{k}_near").any().over("game_id", drive).alias(f"_{k}_claimed") for k in score),
    )
    home = pl.col("_home")
    return df.with_columns(
        _ours=pl.when(home).then("_h").otherwise("_a"),
        _theirs=pl.when(home).then("_a").otherwise("_h"),
        _theirs_new=pl.when(home).then("_a_new").otherwise("_h_new"),
        _claimed=pl.when(home).then("_h_claimed").otherwise("_a_claimed"),
    ).drop(
        [f"_{k}{x}" for k in score for x in ("", "_before", "_high", "_after", "_new", "_made", "_near", "_claimed")]
    )


def _not_a_field_goal(label: pl.Expr) -> pl.Expr:
    """A kick flagged good that was not: only the opponent's score rose and the drive's label is no field goal.

    It is a blocked kick run back or a safety typed "Field Goal Good", or a copy of another drive's kick filed on
    this one. Neither witness is enough alone: the board can show an earlier score posted late, and a drive id that
    holds two drives has one label. So unless the label is a missed kick, the opponent's points must also be new
    ones. A copy is caught only when the opponent's score also rises beside it; the other copies still count.
    """
    missed = label.str.contains(r"(?i)miss")
    rose = pl.when(missed).then("_theirs").otherwise("_theirs_new") > 0
    no_kick = label.replace_strict(DRIVE_RESULT_POINTS, default=0.0, return_dtype=pl.Float64) != 3
    # the CFB and NFL processors write "Not provided" where ESPN sent no label
    labeled = ~label.fill_null("").is_in(["", "Not provided"])
    return (rose & (pl.col("_ours") < 3) & no_kick & labeled).fill_null(False)


def _warn_if_cut_to_snaps(plays: pl.DataFrame) -> None:
    """Warn when every row is a scrimmage play or none is a special-teams one: a whole game has kickoffs.

    Overtime and a live game's first drive can rightly have none, so a frame needs rows from two regulation quarters.
    """
    if "period" in plays.columns:
        quarters = plays["period"].cast(pl.Int64, strict=False)
        if quarters.filter(quarters <= 4).n_unique() < 2:
            return

    def rows(c: str) -> pl.Series:
        return plays[c].cast(pl.Boolean, strict=False).fill_null(False)

    if plays.height and (
        ("scrimmage_play" in plays.columns and rows("scrimmage_play").all())
        or ("sp" in plays.columns and plays["sp"].null_count() < plays.height and not rows("sp").any())
    ):
        warnings.warn(
            "drive points: no special-teams rows, so field goals and late scores are missed; pass every play",
            stacklevel=3,
        )


def with_drive_points(
    plays: pl.DataFrame,
    *,
    drive: str = "drive.id",
    team: str = "pos_team",
    out: str = "drive_pts",
) -> pl.DataFrame:
    """Add ``out``: the points the row's offense (``team``) scored on its drive id (``drive``).

    Run it on EVERY play of the game in feed order, before any scrimmage filter: field goals and kickoff
    returns are special-teams rows. It reads the release's ``td_play`` (else ``touchdown``),
    ``offense_score_play`` and ``fg_made``, and checks them against the scoreboard:

    * a flagged score counts when ESPN marks the row ``scoringPlay``, the offense's score rose by it, or (a
      touchdown) the drive is labeled one. A kickoff whose text repeats the last touchdown does not, nor does
      a kick typed "Field Goal Good" when only the opponent's score rose and the label is no field goal;
    * a fumble or kick touchdown on which only the opponent's score rose is the opponent's. A "Fumble Recovery (Own)"
      touchdown is otherwise the offense's, though the releases flag 10 CFB and 3 NFL of them defensive;
    * a drive with no scoring row at all takes its label's points when the offense's score rose by them
      and no scoring play of its own sits beside the drive: ESPN left the score out of the feed.

    A field goal on a ``penalty_no_play`` row was nullified. Without ``offense_score_play`` and ``fg_made``
    the ``drive.result`` label scores (:data:`DRIVE_RESULT_POINTS`).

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
    _warn_if_cut_to_snaps(plays)
    whole, plays = plays, plays.select(c for c in plays.columns if c in {drive, team, *_READS})

    def flag(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Boolean, strict=False).fill_null(False) if c in have else pl.lit(False)

    ptype = next((c for c in ("type.text", "play_type") if c in have), None)
    kind = (pl.col(ptype) if ptype else pl.lit(None)).cast(pl.Utf8).fill_null("")
    by_drive = [c for c in ("game_id", drive) if c in have]
    by_team = [*by_drive, team]
    ours, theirs = pl.col("_ours"), pl.col("_theirs")

    def posted(points: int) -> pl.Expr:
        return flag("scoringPlay") | (ours >= points).fill_null(True)

    td = flag("td_play") if "td_play" in have else flag("touchdown")
    # a kick run back for a touchdown can be typed "Field Goal Good" with the kicking team flagged as the
    # scorer (10 CFB plays); on a nullified one fg_made stays set (90 NFL). Touchdowns flagged
    # penalty_no_play all stood (4 NFL: replay reversals, a foul after the score), so they count.
    offense = flag("offense_score_play") | kind.str.contains("(Own)", literal=True)
    # not asked of a plain rushing or passing touchdown: its own score can post a row before the drive
    opponents = ((theirs >= 6) & (ours < 6)).fill_null(False) & ~kind.is_in(["Rushing Touchdown", "Passing Touchdown"])
    off_td = (
        (td & offense & (kind != "Field Goal Good") & ~opponents & (posted(6) | (from_label == 7))).any().over(by_team)
    )
    kick = flag("fg_made") & ~td & ~flag("penalty_no_play")
    off_fg = (kick & ~_not_a_field_goal(label) & posted(3)).any().over(by_team)
    unfiled = ~(td | flag("fg_made")).any().over(by_drive)
    board_agrees = ((from_label == 7) & ours.is_between(6, 8)) | ((from_label == 3) & (ours == 3))
    made = (td & offense & (kind != "Field Goal Good")) | kick
    points = (
        pl.when(pl.col(drive).is_null())
        .then(0.0)
        .when(off_td)
        .then(7.0)
        .when(off_fg)
        .then(3.0)
        .when((unfiled & board_agrees & ~pl.col("_claimed")).fill_null(False))
        .then(from_label)
        .otherwise(0.0)
    )
    board = _with_board_moves(_with_home_offense(plays, drive), drive, made)
    return whole.with_columns(board.select(points.alias(out)).to_series())  # no step above moves a row
