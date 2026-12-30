"""cfbfastR's series / first-down decomposition, shared by the CFB and NFL
play-by-play processors (see :func:`add_series_data` for provenance)."""

from __future__ import annotations

from collections.abc import Collection

import polars as pl

__all__ = ["add_series_data"]

#: a try belongs to the score before it: it neither starts a series nor says who has the ball
_TRY_RE = r"(?i)extra point|two.point|2pt|conversion|^pat\b"
#: a play that can end a possession on its own snap
_ENDS_POSSESSION_RE = r"(?i)touchdown|field goal|punt|safety|interception|fumble recovery \(opponent\)|turnover"
_SCORE_RE = r"(?i)touchdown|field goal good|safety"


def _series_start(skip: list[str]) -> pl.Expr:
    """cfbfastR's ``new_series`` rule read past ``skip`` rows (Timeout / End Period), which never start a series.

    ESPN files about a fifth of mid-drive timeouts under the previous drive's id, so on ``new_series`` the
    timeout and the snap after it both read as a drive change: one set of downs became three series. Here the
    drive change and the first-down lag are taken from the last non-skip row of the half, and a half's series
    starts on its first non-skip row.

    ESPN also files two possessions under one drive id (2012 323290201: Oklahoma's touchdown, the kickoff and
    Oklahoma State's drive). So a series starts too where the ball changes hands, and when a team keeps it by
    recovering its own kickoff after a score.
    """
    kind = pl.col("type.text").fill_null("")
    real = pl.col("type.text").is_in(skip).fill_null(False) == False
    kickoff = kind.str.contains("(?i)kickoff")

    def last_real(col: pl.Expr) -> pl.Expr:
        return pl.when(real).then(col).shift(1).forward_fill().over("half")

    first_real = last_real(pl.lit(True)).is_null()
    start = real & (
        first_real
        | (pl.col("drive.id") != last_real(pl.col("drive.id"))).fill_null(False)
        | (last_real((pl.col("first_by_yards") == True).fill_null(False)) == True)
        | (last_real((pl.col("first_by_penalty") == True).fill_null(False)) == True)
    )
    # who has the ball: not a try's row, nor a kickoff filed at the end of the drive before it (one returned
    # for a touchdown is the scorer's)
    play = real & ~kind.str.contains(_TRY_RE) & (~kickoff | start | kind.str.contains("(?i)touchdown"))
    return start | (play & ~kickoff & _new_possession(play, real & kickoff))


def _new_possession(play: pl.Expr, kickoff: pl.Expr) -> pl.Expr:
    """Does this row open a possession of ``pos_team``? ``play`` marks the rows that say who has the ball.

    A lone row given to the other team between two of this team's plays is a feed slip (2009 292462050: one
    North Texas pass filed under Ball State) or a foul on the try, unless it ends the possession itself (a
    one-play touchdown drive): it changes nothing and is not read as the last play.

    A kickoff between two rows of one team opens a possession only after a score: ESPN's 2014 feeds file some
    kickoffs just before the touchdown they followed (400547960).
    """
    kind = pl.col("type.text").fill_null("")
    team = pl.when(play).then(pl.col("pos_team"))
    before = team.shift(1).forward_fill().over("half")
    after = team.shift(-1).backward_fill().over("half")
    slip = ((before == after) & (pl.col("pos_team") != before) & ~kind.str.contains(_ENDS_POSSESSION_RE)).fill_null(
        False
    )

    def last_play(col: pl.Expr) -> pl.Expr:
        return pl.when(play & ~slip).then(col).shift(1).forward_fill().over("half")

    kicks = kickoff.cast(pl.Int32).cum_sum().over("half")
    own_kick = (kicks > last_play(kicks)) & last_play(kind.str.contains(_SCORE_RE))
    return (((pl.col("pos_team") != last_play(pl.col("pos_team"))) | own_kick) & ~slip).fill_null(False)


def add_series_data(
    play_df: pl.DataFrame,
    *,
    penalty: Collection[str],
    normalplay: Collection[str],
    series_start: str | None = None,
    wiped_can_convert: bool = True,
    penalty_awards: pl.Expr | None = None,
) -> pl.DataFrame:
    """Port of cfbfastR's series / first-down decomposition.

    Provenance (verbatim port, bug-for-bug):
        * ``cfbfastR/R/pbp_prep_epa_df_after.R`` L194-298 --
          ``first_by_penalty`` / ``first_by_yards`` row flags, their lag
          ladder, ``new_series``, and the four ``firstD_by_*`` outputs.
        * ``cfbfastR/R/pbp_clean_drive_dat.R`` L18-66 + L300-312 -- the
          half-scoped ``lag(1..3)`` event-flag lags (0-filled at half
          starts) and ``drive_event_number`` (within-drive cumsum of
          non-End rows).
        * ``cfbfastR/R/pbp_clean_pbp_dat.R`` L388-390 -- ``lag_play_type``
          is UNGROUPED on the per-game frame ("End of Half" is not in the
          Timeout/End-Period skip set, so crossing the half boundary is
          inert).

    Emits TWO first-down representations, both Boolean:

    * **Earned family** (``first_down_yards`` / ``first_down_penalty`` /
      ``first_down_earned``) -- flagged on the play that EARNED the first
      down, so the row's own ``pos_team`` is the crediting team. This is
      the COUNTING surface: box/team aggregation sums these grouped by
      ``pos_team``. Mutually exclusive buckets; yards takes precedence.
    * **Series-start family** (``firstD_by_kickoff`` / ``firstD_by_poss``
      / ``firstD_by_penalty`` / ``firstD_by_yards`` + ``new_series``) --
      the verbatim cfbfastR port: flags the first play of the NEW series
      with the cause it began (1-3 rows after an earning conversion, via
      the Timeout/End-Period lag ladder). ``_poss`` / ``_kickoff`` mark
      UNEARNED (happenstance) series starts -- possession change, drive
      start, kickoff -- and must never be counted as earned first downs.
      Not a counting surface: the ladder drops drive-ending conversions
      (TDs, end-of-half) and can double-fire across a Timeout row (the
      Timeout row takes the lag1 branch, the next play the lag2 branch) --
      both faithful to R.

    Args:
        play_df: The play frame after the attribution / ``__after_cols`` stages (``type.text``, ``drive.id``,
            ``half``, ``penalty_1st_conv``, the yardage and play-category flags).
        penalty: Play types (``type.text``) that are penalties.
        normalplay: Play types that are ordinary scrimmage plays.
        series_start: Name of an extra Boolean column to emit, or None for none: ``new_series``'s rule with
            Timeout / End Period rows skipped (see :func:`_series_start`), for numbering series. ``new_series``
            itself stays R's.
        penalty_awards: Rows whose foul gave the offense a first down that neither the text ("1st down") nor the
            foul's name says, or None. College passes the 2004-13 feed's.

    Returns:
        ``play_df`` with the first-down and series-start columns described below.

    A distance of 0 is goal to go from the 10 or farther in ESPN's 2005-2013 college data, with no line to gain: the
    play earns no first down by yards unless its text says "1st down".

    Known divergence from R (documented, benign): R leaves ``firstD_by_yards``
    ``NA`` on rows 1-2 of a half (unfilled lag2/lag3); we emit ``False``.
    """
    to_ep = ["Timeout", "End Period"]
    end_rows = ["End Period", "End of Half", "End of Game"]
    # a declined foul converts nothing on a play another foul wiped out (both leagues pass False; R has no such rule)
    can_convert = pl.lit(wiped_can_convert) | ~pl.col("penalty_no_play").fill_null(False)
    stands = (
        (pl.col("penalty_enforcement") != "play_stands").fill_null(True)
        if "penalty_enforcement" in play_df.columns
        else pl.lit(True)
    )
    # the Fox cleaning pipeline reaches this stage without the attribution
    # columns; a null penalized_team simply disables the auto-first-down
    # foul branch (penalty_1st_conv still counts)
    if "penalized_team" not in play_df.columns:
        play_df = play_df.with_columns(penalized_team=pl.lit(None, dtype=pl.Int32))

    play_df = _conversion_events(play_df, penalty, normalplay, can_convert, end_rows)
    play_df = _earned_yards(play_df, normalplay, penalty, can_convert)
    play_df = _earned_penalties(play_df, stands, end_rows, penalty_awards)
    play_df = _half_history(play_df)
    play_df = _series_boundaries(play_df, to_ep)
    if series_start:
        play_df = play_df.with_columns(**{series_start: _series_start(to_ep)})
    return play_df.drop(
        "first_by_penalty",
        "first_by_yards",
        "drive_event",
        "drive_event_number",
        "lag_play_type",
        "lag_play_type2",
        "lag_first_by_penalty",
        "lag_first_by_penalty2",
        "lag_first_by_penalty3",
        "lag_first_by_yards",
        "lag_first_by_yards2",
        "lag_first_by_yards3",
        "lag_change_of_pos_team_srs",
        "lag_change_of_pos_team2_srs",
        "lag_change_of_pos_team3_srs",
        "lag_kickoff_play",
        "lag_kickoff_play2",
        "lag_punt",
        "lag_punt2",
        "lag_downs_turnover",
        "lag_downs_turnover2",
        "lag_turnover_vec",
        "lag_turnover_vec2",
        "lag_scoring_play",
        "lag_scoring_play2",
        "half_row",
        "lag_drive_id",
    )


def _conversion_events(
    play_df: pl.DataFrame,
    penalty: Collection[str],
    normalplay: Collection[str],
    can_convert: pl.Expr,
    end_rows: list[str],
) -> pl.DataFrame:
    """Flag events that can start the next series under the legacy conversion rules."""
    return play_df.with_columns(
        first_by_penalty=pl.when(
            (pl.col("type.text").is_in(penalty)).and_(pl.col("penalty_1st_conv") == True),
        )
        .then(True)
        .when(
            (pl.col("type.text").is_in(penalty))
            .and_(can_convert)
            .and_(pl.col("penalty_declined") == True)
            .and_(pl.col("penalty_offset") == True)
            .and_(pl.col("penalty_1st_conv") == False)
            .and_(pl.col("statYardage") > pl.col("start.distance")),
        )
        .then(True)
        .when(
            (pl.col("type.text").is_in(penalty))
            .and_(can_convert)
            .and_(pl.col("penalty_declined") == True)
            .and_(pl.col("penalty_offset") == False)
            .and_(pl.col("penalty_1st_conv") == False)
            .and_(pl.col("statYardage") >= pl.col("start.distance")),
        )
        .then(True)
        .otherwise(False),
        first_by_yards=(
            (pl.col("type.text").is_in(normalplay)).or_(pl.col("type.text") == "Fumble Recovery (Own)")
        ).and_(
            # a snap whose distance the feed lost (CFB NM-0293) converts when its text says so
            pl.when(pl.col("start.distance").is_null())
            .then(
                pl.col("text").str.contains(r"(?i)\b1st down\b") & ~pl.col("text").str.contains(r"(?i)short of|penalty")
            )
            .otherwise(pl.col("statYardage") >= pl.col("start.distance"))
        ),
        drive_event=pl.col("type.text").is_in(end_rows) == False,
    )


def _earned_yards(
    play_df: pl.DataFrame, normalplay: Collection[str], penalty: Collection[str], can_convert: pl.Expr
) -> pl.DataFrame:
    ruling = pl.col("text").str.replace(r"(?is)\(original play:.*$", "")
    return play_df.with_columns(
        # --- Earned-first-down family (conversion-row, snap-attributed) ---
        # Unlike the series-start firstD_by_* family below (which flags
        # the first play of the NEW series, 1-3 rows after the fact),
        # these flag the play that EARNED the first down, so the row's
        # own pos_team is the crediting team -- no lag attribution
        # ambiguity, and drive-ending conversions (TDs, end-of-half)
        # are captured. Kickoffs / punts / PATs / non-play rows are
        # excluded by the play-type lists. Buckets are mutually
        # exclusive; yards takes precedence (official scoring: if the
        # play reached the line to gain, penalty yardage is moot).
        first_down_yards=pl.when(
            # 1) vendor text marker -- ESPN's play text writes an
            # explicit "1ST down"/"1ST DOWN" on converting plays; where
            # present it is per-play ground truth and overrides the
            # derived rule (it counts spot/distance-data mismatches and
            # the occasional goal-to-go TD the stat crew credited).
            # Penalty-involved rows are excluded here so accepted-penalty
            # conversions keep routing to the penalty bucket.
            # A review's reversed call is not the ruling: "for 4 yards ... CALL OVERTURNED. (Original
            # Play: ... for 5 yards ..., 1ST DOWN)" is no first down (160 released plays, 2025-26).
            (ruling.str.contains(r"(?i)\b1st down\b").fill_null(False))
            .and_(pl.col("text").str.contains("(?i)short of") == False)
            .and_(pl.col("text").str.contains("(?i)penalty") == False)
            .and_(
                (
                    pl.col("type.text").is_in(
                        [
                            *normalplay,
                            "Passing Touchdown",
                            "Rushing Touchdown",
                            "Pass Reception Touchdown",
                            "Fumble Recovery (Own) Touchdown",
                        ],
                    )
                ).or_(
                    # fumble rows keep the marker only when possession
                    # was retained (own recovery)
                    (pl.col("type.text").is_in(["Fumble", "Fumble Recovery (Own)"])).and_(
                        pl.col("change_of_pos_team") == False,
                    ),
                ),
            ),
        )
        .then(True)
        .when(
            # 2) derived rule
            (
                (pl.col("type.text").is_in(normalplay)).or_(
                    # offensive scrimmage TDs reach the line to gain but
                    # sit outside normalplay (own play-type strings) --
                    # which the series ladder misses (next row is a
                    # kickoff / new possession).
                    pl.col("type.text").is_in(
                        [
                            "Passing Touchdown",
                            "Rushing Touchdown",
                            "Pass Reception Touchdown",
                            "Fumble Recovery (Own) Touchdown",
                        ],
                    ),
                )
            )
            .and_(pl.col("statYardage") >= pl.col("start.distance"))
            .and_(pl.col("start.distance") > 0)
            # goal-to-go has NO line to gain, so nothing can earn a
            # first down there (a goal-to-go TD scores without one) --
            # verified vs the ESPN box: e.g. 401032062/BYU is exact
            # only when the 4 goal-to-go TDs are excluded.
            .and_(pl.col("start.distance") < pl.col("start.yardsToEndzone"))
            # a penalty-wiped play earns nothing by yards (the accepted
            # penalty path below handles any awarded first down).
            # penalty_negated_play is TRI-STATE: null means the
            # enforcement class is unknown, not that the play was
            # wiped -- only a CONFIRMED wipe blocks the yards credit
            # (null == False is null in polars and would silently
            # drop the whole branch).
            .and_(pl.col("penalty_negated_play").fill_null(False) == False)
            .and_(pl.col("penalty_no_play").fill_null(False) == False),
        )
        .then(True)
        .when(
            # 3) declined / offset penalty where the play result stood and
            # converted (cfbfastR first_by_penalty branches 2-3; officially
            # these are first downs by yards, so they bucket here)
            (pl.col("type.text").is_in(penalty))
            .and_(can_convert)
            .and_(pl.col("penalty_declined") == True)
            .and_(pl.col("penalty_1st_conv") == False)
            .and_(pl.col("start.distance") > 0)
            .and_(
                ((pl.col("penalty_offset") == True).and_(pl.col("statYardage") > pl.col("start.distance"))).or_(
                    (pl.col("penalty_offset") == False).and_(
                        pl.col("statYardage") >= pl.col("start.distance"),
                    ),
                ),
            ),
        )
        .then(True)
        .otherwise(False),
    )


def _earned_penalties(
    play_df: pl.DataFrame, stands: pl.Expr, end_rows: list[str], awards: pl.Expr | None = None
) -> pl.DataFrame:
    awarded = pl.lit(False) if awards is None else awards.fill_null(False)
    return play_df.with_columns(
        first_down_penalty=(
            ((pl.col("penalty_1st_conv") == True) | awarded).or_(
                # accepted automatic-first-down foul by the DEFENSE whose
                # text lacks the "1st down" phrase (era/vendor dependent).
                # NCAA automatic-first-down fouls ONLY: DPI, roughing the
                # passer/kicker/snapper, targeting. Personal foul /
                # facemask / horse collar are 15 yards WITHOUT an
                # automatic first down in NCAA (unlike the NFL) and were
                # measured to over-fire. Gated on the text-resolved
                # penalized_team (binary home/away match) -- this branch
                # was rejected while attribution ran ~50% reliable and
                # re-added once the token matcher fixed it.
                (
                    pl.col("text")
                    .str.contains(
                        r"(?i)pass interference|roughing the (?:passer|kicker|snapper)|targeting",
                    )
                    .fill_null(False)
                )
                .and_(pl.col("text").str.contains("(?i)penalty").fill_null(False))
                .and_(pl.col("penalty_declined") == False)
                .and_(pl.col("penalty_offset") == False)
                .and_(pl.col("penalized_team").is_not_null())
                .and_(pl.col("penalized_team") != pl.col("pos_team"))
                .and_(pl.col("change_of_pos_team") == False)
                .and_(pl.col("type.text").is_in([*end_rows, "Timeout"]) == False)
                # a foul outside the play's own ruling (CFB: a touchdown's try, a review's reversed call) left
                # the play standing ("play_stands"), so it awarded no first down
                .and_(stands),
            )
        )
        .and_(pl.col("first_down_yards") == False)
        # kickoff rows only: pos_team flips on kickoffs so a penalty
        # first down there would mis-credit. Punt rows are NOT
        # excluded -- roughing the kicker/snapper happens on punts and
        # awards the KICKING team (= pos_team at snap) the first down.
        .and_(pl.col("kickoff_play") == False),
    ).with_columns(
        first_down_earned=(pl.col("first_down_yards") == True).or_(pl.col("first_down_penalty") == True),
    )


def _half_history(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        drive_event_number=pl.col("drive_event").cast(pl.Int32).cum_sum().over("drive.id"),
        # lag_play_type is ungrouped in R (pbp_clean_pbp_dat.R L388-390);
        # fill "" so is_in() is False like R's NA %in% -> FALSE.
        lag_play_type=pl.col("type.text").shift(1).fill_null(""),
        lag_play_type2=pl.col("type.text").shift(2).fill_null(""),
        # Half-scoped event-flag lags, 0-filled at half starts. R fills
        # via half_event_number %in% 1..k; within-half shift(k) is null
        # exactly on those rows (End rows carry all-False flags, so the
        # half_play_number nuance on scoring_play is inert).
        lag_first_by_penalty=pl.col("first_by_penalty").shift(1).over("half").fill_null(False),
        lag_first_by_penalty2=pl.col("first_by_penalty").shift(2).over("half").fill_null(False),
        lag_first_by_penalty3=pl.col("first_by_penalty").shift(3).over("half").fill_null(False),
        lag_first_by_yards=pl.col("first_by_yards").shift(1).over("half").fill_null(False),
        lag_first_by_yards2=pl.col("first_by_yards").shift(2).over("half").fill_null(False),
        lag_first_by_yards3=pl.col("first_by_yards").shift(3).over("half").fill_null(False),
        lag_change_of_pos_team_srs=pl.col("change_of_pos_team").shift(1).over("half").fill_null(False),
        lag_change_of_pos_team2_srs=pl.col("change_of_pos_team").shift(2).over("half").fill_null(False),
        lag_change_of_pos_team3_srs=pl.col("change_of_pos_team").shift(3).over("half").fill_null(False),
        lag_kickoff_play=pl.col("kickoff_play").shift(1).over("half").fill_null(False),
        lag_kickoff_play2=pl.col("kickoff_play").shift(2).over("half").fill_null(False),
        lag_punt=pl.col("punt").shift(1).over("half").fill_null(False),
        lag_punt2=pl.col("punt").shift(2).over("half").fill_null(False),
        lag_downs_turnover=pl.col("downs_turnover").shift(1).over("half").fill_null(False),
        lag_downs_turnover2=pl.col("downs_turnover").shift(2).over("half").fill_null(False),
        lag_turnover_vec=pl.col("turnover_vec").shift(1).over("half").fill_null(False),
        lag_turnover_vec2=pl.col("turnover_vec").shift(2).over("half").fill_null(False),
        lag_scoring_play=pl.col("scoring_play").shift(1).over("half").fill_null(False),
        lag_scoring_play2=pl.col("scoring_play").shift(2).over("half").fill_null(False),
        half_row=pl.int_range(pl.len()).over("half"),
        lag_drive_id=pl.col("drive.id").shift(1).over("half"),
    )


def _series_boundaries(play_df: pl.DataFrame, to_ep: list[str]) -> pl.DataFrame:
    """Distinguish kicks, possession changes and conversions when starting the next set of downs."""
    return play_df.with_columns(
        new_series=pl.when(pl.col("half_row") == 0)
        .then(True)
        .when(pl.col("drive.id") != pl.col("lag_drive_id"))
        .then(True)
        .when(pl.col("lag_first_by_yards") == True)
        .then(True)
        .when(pl.col("lag_first_by_penalty") == True)
        .then(True)
        .otherwise(False),
        # R: kickoff_play == 1 & down == 1. ESPN's raw start.down on
        # kickoff rows is era-dependent junk (0 pre-normalization) and
        # __process_epa's kick_mask later substitutes down=1 on every
        # kickoff row -- the normalized-down semantics the R engine
        # sees natively on CFBD input -- so the down guard is vacuous.
        firstD_by_kickoff=pl.col("kickoff_play") == True,
        firstD_by_poss=pl.when(
            # 1-L.I) start by play after kickoff
            (pl.col("lag_play_type").is_in(to_ep) == False)
            .and_(pl.col("drive_event_number") == 2)
            .and_(pl.col("lag_kickoff_play") == True)
            .and_(pl.col("kickoff_play") == False),
        )
        .then(True)
        .when(
            # 1-L.II) same, one non-play event in between
            (pl.col("lag_play_type").is_in(to_ep))
            .and_(pl.col("lag_play_type2").is_in(to_ep) == False)
            .and_(pl.col("drive_event_number") == 3)
            .and_(pl.col("lag_kickoff_play2") == True)
            .and_(pl.col("kickoff_play") == False),
        )
        .then(True)
        .when(
            # 2-L.I) start by change of pos_team
            (pl.col("lag_play_type").is_in(to_ep) == False)
            .and_(pl.col("lag_change_of_pos_team_srs") == True)
            .and_(
                (pl.col("lag_punt") == True)
                .or_(pl.col("lag_downs_turnover") == True)
                .or_(pl.col("lag_turnover_vec") == True),
            ),
        )
        .then(True)
        .when(
            # 2-L.II) same, one non-play event in between
            (pl.col("lag_play_type").is_in(to_ep))
            .and_(pl.col("lag_change_of_pos_team2_srs") == True)
            .and_(pl.col("lag_play_type2").is_in(to_ep) == False)
            .and_(
                (pl.col("lag_punt2") == True)
                .or_(pl.col("lag_downs_turnover2") == True)
                .or_(pl.col("lag_turnover_vec2") == True),
            ),
        )
        .then(True)
        .when(
            # 3-L.I) start by opponent scoring play
            (pl.col("lag_play_type").is_in(to_ep) == False)
            .and_(pl.col("lag_scoring_play") == True)
            .and_(pl.col("kickoff_play") == False),
        )
        .then(True)
        .when(
            # 3-L.II) same, one non-play event in between
            (pl.col("lag_play_type").is_in(to_ep))
            .and_(pl.col("lag_play_type2").is_in(to_ep) == False)
            .and_(pl.col("lag_scoring_play2") == True)
            .and_(pl.col("kickoff_play") == False),
        )
        .then(True)
        .when(
            # 4) start-of-half plays start drives
            (pl.col("drive_event_number") == 1).and_(pl.col("kickoff_play") == False),
        )
        .then(True)
        .otherwise(False),
        firstD_by_penalty=pl.when(
            (pl.col("lag_first_by_penalty") == True)
            .and_(pl.col("lag_change_of_pos_team_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep) == False),
        )
        .then(True)
        .when(
            (pl.col("lag_first_by_penalty2") == True)
            .and_(pl.col("lag_change_of_pos_team2_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep)),
        )
        .then(True)
        .when(
            (pl.col("lag_first_by_penalty3") == True)
            .and_(pl.col("lag_change_of_pos_team3_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep))
            .and_(pl.col("lag_play_type2").is_in(to_ep)),
        )
        .then(True)
        .otherwise(False),
        firstD_by_yards=pl.when(
            (pl.col("lag_first_by_yards") == True)
            .and_(pl.col("lag_change_of_pos_team_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep) == False),
        )
        .then(True)
        .when(
            (pl.col("lag_first_by_yards2") == True)
            .and_(pl.col("lag_change_of_pos_team2_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep)),
        )
        .then(True)
        .when(
            (pl.col("lag_first_by_yards3") == True)
            .and_(pl.col("lag_change_of_pos_team3_srs") == False)
            .and_(pl.col("lag_play_type").is_in(to_ep))
            .and_(pl.col("lag_play_type2").is_in(to_ep)),
        )
        .then(True)
        .otherwise(False),
    )
