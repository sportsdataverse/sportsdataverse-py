"""Ordered CFB win probability adjustments shared by spread and naive predictions."""

from __future__ import annotations

from collections.abc import Collection as _Collection
from typing import NamedTuple

import numpy as np
import polars as pl

from sportsdataverse.cfb._end_state import _in_same_half
from sportsdataverse.cfb._epa import _CLOCK_STOPPAGES, _TRY_ATTEMPT_TEXT, _TRY_TYPES, _penalty_before_try
from sportsdataverse.cfb.model_vars import OT_SHOOTOUT_FROM_PERIOD, kickoff_vec


def _next(col: pl.Expr, skip: pl.Expr) -> pl.Expr:
    """``col`` on the first row after this one that is not ``skip``."""
    return pl.when(skip).then(None).otherwise(col).backward_fill().shift(-1)


def _first_shootout_period() -> pl.Expr:
    """Season-specific first shootout period, null before the rule existed."""
    shootout_from = pl.lit(None, dtype=pl.Int64)
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        shootout_from = pl.when(pl.col("season") >= first_season).then(first_period).otherwise(shootout_from)
    return shootout_from


def _ot_no_touchdown_before(columns: _Collection[str]) -> pl.Expr:
    """Overtime rows where a try row is a two-point shootout attempt, not a touchdown's try.

    The season's rule set (:data:`~sportsdataverse.cfb.model_vars.OT_SHOOTOUT_FROM_PERIOD`)
    decides: none before 2019; in 2019-20 every period from the fifth overtime (period 9) on,
    from 2021 every period from the third (period 7) on. ESPN's period label is not reliable
    in overtime, so a shootout-era row labeled earlier also counts when its last play
    (dead-ball rows skipped) was not a touchdown: 401628439 (2024) files its attempts as
    period 5. And a row labeled inside the shootout counts even after a touchdown, which
    ESPN files out of order (401112489's winning try, period 10, follows the two
    second-overtime touchdowns). A touchdown ESPN typed as the play ("... fumbled, recovered
    by Navy Jake Zuzek in the end zone for a TD", typed "Rush", 322802005 in overtime)
    counts by its text.
    """
    dead = pl.col("type.text").is_in(_CLOCK_STOPPAGES) | _penalty_before_try()

    def last(col: str) -> pl.Expr:
        return pl.when(dead).then(None).otherwise(pl.col(col)).forward_fill().shift(1)

    last_td = last("type.text").str.contains("(?i)touchdown").fill_null(False)
    if "td_play" in columns:
        last_td = last_td | (last("td_play") == True).fill_null(False)  # noqa: E712
    shootout_from = _first_shootout_period()
    period = pl.col("period.number")
    in_shootout = (period >= 5) & ((period >= shootout_from) | ~last_td)
    return shootout_from.is_not_null() & in_shootout


def _tied_ot_handoff(df: pl.DataFrame) -> pl.Expr:
    """Require consecutive overtime rounds and a confirmed tie on the next snap (401862694805)."""
    required = {"period.number", "start.homeScore", "start.awayScore", "end.homeScore", "end.awayScore"}
    # A period assigned to the score alone can split a drive (401404157).
    # Keep the existing order diagnostic and never bridge a reversing feed.
    if not required <= set(df.columns) or not df["period.number"].is_sorted():
        return pl.lit(False)
    timeout = pl.col("type.text") == "Timeout"
    period = pl.col("period.number")
    return (
        (period >= 5)
        & (_next(period, timeout) == period + 1)
        & (pl.col("end.homeScore") == pl.col("end.awayScore"))
        & (_next(pl.col("start.homeScore"), timeout) == pl.col("end.homeScore"))
        & (_next(pl.col("start.awayScore"), timeout) == pl.col("end.awayScore"))
    ).fill_null(False)


class _TryHandoff(NamedTuple):
    before_try: pl.Expr
    inherits: pl.Expr
    board: pl.Expr


class _KickoffHandoff(NamedTuple):
    touchback: pl.Expr
    penalty: pl.Expr
    after_try: pl.Expr
    board: pl.Expr


class _NextPlay(NamedTuple):
    team: pl.Expr
    same_stretch: pl.Expr
    has_board: pl.Expr


def _try_handoff(play_df: pl.DataFrame, suffix: str) -> _TryHandoff:
    """Carry the touchdown's ending probability into its try in the receiving row's frame."""
    wa = f"wp_after{suffix}"
    # Dead-ball rows between a touchdown and its try: the clock stoppages and a penalty
    # walked off before the try. The penalty inherits the touchdown's end state like a
    # timeout, instead of the model's placeholder (282710130: the touchdown ends at 0.081,
    # the penalty started at 0.799).
    t = pl.col("type.text")
    dead_ball = t.is_in(_CLOCK_STOPPAGES) | _penalty_before_try()

    def _last_play(col: str) -> pl.Expr:
        # ``col`` on the last row before this one that is not a dead-ball row
        return pl.when(dead_ball).then(None).otherwise(pl.col(col)).forward_fill().shift(1)

    # The touchdown before a try row is the last play before it that is not a dead-ball
    # row. What it hands over is its end state scored for its END team: the model's
    # own end prediction when it kept its frame, and the end view restated with the end
    # team's margin (``_wa_flip``, as B14 uses it) when ESPN flipped a scoring play's
    # end.team to the scorer -- a pick-six, a punt or fumble return. The plain end view of
    # such a row is the scorer at its own 1 trailing by the lead it just took.
    td_start, td_end = _last_play("start.pos_team.id"), _last_play("end.pos_team.id")
    td_kept_frame = td_start == td_end
    td_flipped_score = (
        (td_start != td_end)
        & (_last_play("scoringPlay") == True)  # noqa: E712
        # a two-point try of an overtime shootout is a scoring play whose end team is the
        # next team to try; it is not a touchdown to hand over from
        & ~_last_play("type.text").is_in(_TRY_TYPES)
    )
    td_wp_after = pl.when(td_kept_frame).then(_last_play(wa)).otherwise(_last_play(f"_wa_flip{suffix}"))
    # The row takes it when it is a try of the touchdown's end team, or a clock stoppage
    # just before a try when either the stoppage or the try is that team's. ESPN credits a
    # stoppage to either team, so the value is restated for the stoppage's own team.
    team = pl.col("start.pos_team.id")
    before_try = dead_ball & _next(t, dead_ball).is_in(_TRY_TYPES)
    takes_over = (t.is_in(_TRY_TYPES) & (td_end == team)) | (
        before_try & ((td_end == team) | (td_end == _next(team, dead_ball)))
    )
    # A try ESPN typed as a snap or a penalty (400548445: a two-point "pass incomplete" after the
    # touchdown; 401636876: a "Penalty" two-point attempt) takes over too. Unpinned, its board was the
    # model's placeholder, and once wp_after chained the touchdown and its try traded about 0.6 of WPA.
    # It follows a scoring touchdown in its period and is neither a typed try nor a kickoff: a "Penalty"
    # whose text names the attempt, or a row of the touchdown's end team snapped from the try spot or
    # named as an attempt. The spot keeps out the next possession's first snap, which ESPN files under
    # the same overtime period (401643724: Hankerson's run from the 25).
    if {"text", "period.number", "start.yardsToEndzone"} <= set(play_df.columns):
        at_try = pl.col("start.yardsToEndzone").is_in([2, 3]) | pl.col("text").str.contains(_TRY_ATTEMPT_TEXT)
        untyped_try = (
            _last_play("type.text").str.contains("Touchdown")
            & (_last_play("scoringPlay") == True)  # noqa: E712
            & (_last_play("period.number") == pl.col("period.number"))
            & ~dead_ball
            & ~t.is_in(list(_TRY_TYPES) + list(kickoff_vec))
            & ~pl.col("text").str.contains("(?i)kick ?off")  # a kickoff ESPN typed "Fumble" (401754610)
            & pl.when(t == "Penalty")
            .then(pl.col("text").str.contains(_TRY_ATTEMPT_TEXT))
            .otherwise((team == td_end) & at_try)
        ).fill_null(False)
        takes_over = takes_over | untyped_try
    # An overtime shootout attempt (``_ot_no_touchdown_before``: the season's rule set,
    # ``model_vars.OT_SHOOTOUT_FROM_PERIOD``) is not a try after a touchdown, typed or not. ESPN often
    # leaves its team empty and the fill copies the previous attempt's (401282146: Finley's and Young's
    # attempts both 333), so each attempt took the other team's end state (17 of 31 pairs).
    if "period.number" in play_df.columns:
        takes_over = takes_over & ~_ot_no_touchdown_before(play_df.columns)
    return _TryHandoff(
        before_try,
        takes_over & (td_kept_frame | td_flipped_score) & team.is_not_null(),
        pl.when(team == td_end).then(td_wp_after).otherwise(1 - td_wp_after),
    )


def _kickoff_handoff(play_df: pl.DataFrame, suffix: str) -> _KickoffHandoff:
    """Resolve a try, its following penalty and the receiving team's kickoff state."""
    t = pl.col("type.text")
    team = pl.col("start.pos_team.id")
    wb = f"wp_before{suffix}"
    wt = f"wp_touchback{suffix}"
    # B5: the penalty-assessed-on-kickoff play takes the touchback wp_before too
    # (0.36-live L5095), alongside the existing kickoff_vec substitution. The flag is
    # only present on the full-pipeline frame; guard on its presence so the helper
    # stays callable on a minimal synthetic frame (kickoff-only fallback).
    touchback_mask = pl.col("type.text").is_in(kickoff_vec)
    if "penalty_assessed_on_kickoff" in play_df.columns:
        touchback_mask = touchback_mask.or_(pl.col("penalty_assessed_on_kickoff") == True)
    # A try hands over the same way: its wp_after is the next row's wp_before, restated for
    # the try's team. After a try the next row is the kickoff (or the penalty walked off on
    # it), whose wp_before is the receiver's touchback view; a try that ends a half hands to
    # the second-half kickoff, the board at the break. The model's own end state scored
    # ESPN's placeholder for the try's end (down -1, 70 yards out). An overtime try is
    # followed by the next possession's snap, not a kickoff, and keeps it.
    stoppage = t.is_in(_CLOCK_STOPPAGES)
    # A penalty walked off on the kickoff spot after the try (282432641: "Extra Point
    # Missed", "Penalty", "Kickoff", all 8:32) is dead-ball the same way: the try hands
    # to the kickoff through it, and the penalty row sits on that board.
    # every penalty in a run walked off before the kickoff (a stoppage may sit between them)
    penalty_before_kick = (t == "Penalty") & _next(touchback_mask.fill_null(False), stoppage | (t == "Penalty"))
    skip_after_try = stoppage | penalty_before_kick
    # the kickoff's wp_before as it will stand once the touchback overlay below has run
    kick_team = _next(team, skip_after_try)
    kick_wb = _next(pl.when(touchback_mask).then(pl.col(wt)).otherwise(pl.col(wb)), skip_after_try)
    # A made field goal hands over the same way: the kicking team kicks off next. Its own
    # end state is the kicker's snap at the spot with the points counted -- a team that
    # has the ball -- which the model read as possession: 11.0% of 2025's made field
    # goals missed the next row's board by more than 5 points, up to 50 late in the
    # fourth (Louisville's tying kick in 401754554 published +30.9%; the board says +3.4).
    try_to_kickoff = (
        (t.is_in(_TRY_TYPES) | penalty_before_kick | (t == "Field Goal Good"))
        & _next(touchback_mask.fill_null(False), skip_after_try)
        & team.is_not_null()
        & kick_team.is_not_null()
    )
    kick_board = pl.when(kick_team == team).then(kick_wb).otherwise(1 - kick_wb)
    return _KickoffHandoff(touchback_mask, penalty_before_kick & kick_team.is_not_null(), try_to_kickoff, kick_board)


def _next_play(play_df: pl.DataFrame, suffix: str) -> _NextPlay:
    """Find the next real snap and decide whether its state can cross the boundary."""
    team = pl.col("start.pos_team.id")
    t = pl.col("type.text")
    wb = f"wp_before{suffix}"
    lead_team = _next(team, t == "Timeout")
    # its period and half: a board carries across a quarter of one half, not into another overtime period
    # (401112489 files a sixth-overtime attempt right after a second-overtime touchdown)
    # (a minimal frame without period.number/half, as the unit tests build, chains everywhere)
    lead_same_stretch = (
        _in_same_half(lambda c: _next(pl.col(c), t == "Timeout")) | _tied_ot_handoff(play_df)
        if {"period.number", "half"} <= set(play_df.columns)
        else pl.lit(True)
    )
    # A completed pass or rush followed by a touchdown in the same drive
    # and the same repaired round still hands off to it (401525529).
    # A flag before a field goal is insufficient evidence (401404157).
    if {"period", "period.number", "drive.id", "scoringPlay"} <= set(play_df.columns):
        period = pl.col("period")
        same_drive_score = (
            (pl.col("period.number") >= 5)
            & (pl.col("period.number") < period)
            & (pl.col("period.number").shift(-1) == period)
            & (period.shift(-1) == period)
            & (pl.col("drive.id") == pl.col("drive.id").shift(-1))
            & (team == team.shift(-1))
            & t.is_in(["Rush", "Pass Reception"])
            & t.shift(-1).str.contains("Touchdown")
            & pl.col("scoringPlay").shift(-1)
        )
        lead_same_stretch = lead_same_stretch | same_drive_score.fill_null(False)
    # and the next real row has a board of its own: _next back-fills nulls, so without this a row
    # before a board-less row would borrow a later row's board but restate it for the next row's team
    lead_has_board = _next(pl.col(wb).is_not_null(), t == "Timeout")
    return _NextPlay(lead_team, lead_same_stretch, lead_has_board)


def _before_snap(
    play_df: pl.DataFrame,
    suffix: str,
    attempt: _TryHandoff,
    kickoff: _KickoffHandoff,
    lead: _NextPlay,
) -> pl.DataFrame:
    """Set the before state, then restate it for timeouts before building team and lead columns."""
    team = pl.col("start.pos_team.id")
    t = pl.col("type.text")
    lead_team, lead_same_stretch, lead_has_board = lead
    wb = f"wp_before{suffix}"
    wt = f"wp_touchback{suffix}"
    dwb = f"def_wp_before{suffix}"
    hwb = f"home_wp_before{suffix}"
    awb = f"away_wp_before{suffix}"
    lwb = f"lead_wp_before{suffix}"
    lwb2 = f"lead_wp_before2{suffix}"
    # A penalty before a shootout attempt carries the upcoming attempt's board, just
    # like a timeout. Otherwise 401866418877 borrows a penalty's placeholder WP and
    # the successful two-point rush loses 42 percentage points for the scoring team.
    shootout_penalty = (
        _penalty_before_try() & _ot_no_touchdown_before(play_df.columns)
        if "period.number" in play_df.columns
        else pl.lit(False)
    )
    return (
        play_df.with_columns(
            pl.when(kickoff.touchback)
            .then(pl.col(wt))
            # A try row starts where the touchdown ended: row N's wp_after is row N+1's
            # wp_before within a possession. The model read the try's placeholder start
            # as a live snap at the 3 and ran 0.04 above the touchdown's end state (the
            # board with the TD counted, the other team about to receive) on 2014-26
            # tries, 0.14 in 401234597. A timeout between the two scores the same
            # placeholder, so it inherits too, stated for its own team. After a return or
            # defensive touchdown the try is the end team's, and the touchdown's own wp_after
            # (borrowed from the next row below) is this value restated for the team that
            # gave up the score. The NFL twin (nfl/ep_wp.py) does the same.
            .when(attempt.inherits)
            .then(attempt.board)
            .when(kickoff.penalty)
            .then(kickoff.board)
            .otherwise(pl.col(wb))
            .alias(wb),
        )
        .with_columns(
            # ACC-0304: an overtime Timeout row is filed under whichever team called it, with the
            # start state of the row before, so the overtime rules value a stale, often impossible
            # state: 401677087's three "Timeout San José State" rows before the first overtime snap
            # read 0.94 / 0.89 / 0.92 between a 0.50 horn and a 0.51 first snap (27 of 281 overtime
            # Timeout rows in 2014-25 sat more than 0.10 off the next snap's board). The row is a
            # stoppage: it takes the next real snap's board in its period, restated for its team. Its
            # WPA stays 0 (wp_after = wp_before below) and the chain already reads past it.
            # A regulation Timeout is the same stoppage and takes the next snap's board in its half:
            # the booster scored its stale start (often the previous play's, at the previous clock),
            # and in the 404 reprocessed 2014-25 overtime games 44 of the 3,192 regulation Timeout rows with
            # a next snap in the same quarter sat more than 0.10 off its board, up to 0.62 (401012878, 1:46 left).
            pl.when(
                ((t == "Timeout") | shootout_penalty)
                & lead_has_board
                & lead_same_stretch
                & lead_team.is_not_null()
                & team.is_not_null()
            )
            .then(
                pl.when(lead_team == team)
                .then(_next(pl.col(wb), t == "Timeout"))
                .otherwise(1 - _next(pl.col(wb), t == "Timeout"))
            )
            # A game in progress whose newest row is that Timeout has no next snap yet and keeps the row's
            # own value until it posts: ESPN usually stamps the Timeout with the coming snap's start state
            # (the previous snap's board is further off: > 0.10 on 57 of 252 such 2014-25 rows).
            .otherwise(pl.col(wb))
            .alias(wb),
        )
        .with_columns(
            (1 - pl.col(wb)).alias(dwb),
        )
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col(wb))
            .otherwise(pl.col(dwb))
            .alias(hwb),
            pl.when(pl.col("start.pos_team.id") != pl.col("homeTeamId"))
            .then(pl.col(wb))
            .otherwise(pl.col(dwb))
            .alias(awb),
        )
        .with_columns(
            # EX-3.4-b: the board a play hands to is the next real row's; a Timeout row is
            # filed under the team that called it with the stale start state of the play
            # before (401856679: the interception read OU's pre-pick board, 0.52, not 0.37);
            # lead_wp_before2 is the real row after that. Only Timeout rows are skipped, not
            # _CLOCK_STOPPAGES: the End Period / End of Half branches below read that row's board.
            _next(pl.col(wb), pl.col("type.text") == "Timeout").alias(lwb),
            _next(_next(pl.col(wb), pl.col("type.text") == "Timeout"), pl.col("type.text") == "Timeout").alias(lwb2),
        )
    )


def _end_margin(play_df: pl.DataFrame) -> pl.Expr:
    """Use the absolute score in the starting team's frame, including game-ending safeties."""
    if "end.homeScore" in play_df.columns and "end.awayScore" in play_df.columns:
        # B7: stated from the START-possession team's point of view, because that is
        # the perspective wp_after carries everywhere else (see the mapping below).
        # The game-ender branches are the only ones that would otherwise be written in
        # the END team's terms, and on a possession-flipping final play -- a safety, a
        # pick six -- the two differ.
        return (
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("end.homeScore").cast(pl.Int64) - pl.col("end.awayScore").cast(pl.Int64))
            .otherwise(pl.col("end.awayScore").cast(pl.Int64) - pl.col("end.homeScore").cast(pl.Int64))
        )
    return pl.col("pos_score_diff_end")


def _after_snap(
    play_df: pl.DataFrame,
    suffix: str,
    wp_after_raw: np.ndarray,
    before_try: pl.Expr,
    kickoff: _KickoffHandoff,
    lead: _NextPlay,
) -> pl.DataFrame:
    """Prefer known results, then resolve half and possession changes in the starting frame."""
    team = pl.col("start.pos_team.id")
    lead_team, lead_same_stretch, lead_has_board = lead
    end_team_score_diff = _end_margin(play_df)
    wb = f"wp_before{suffix}"
    wa = f"wp_after{suffix}"
    lwb = f"lead_wp_before{suffix}"
    # The game's last play: a game that ends on a Timeout row ends on the play before it (C-NF-12),
    # which ends the game whatever WP the trailing Timeout row was scored at.
    real_play = pl.col("type.text").fill_null("") != "Timeout"
    last_play_number = pl.when(real_play).then(pl.col("game_play_number")).max()
    return play_df.with_columns(
        # a stoppage just before a try took the touchdown's wp_after above and does not move it
        pl.when(pl.col("type.text").is_in(["Timeout"]) | before_try)
        .then(pl.col(wb))
        .when(
            (pl.col("status_type_completed") == True)
            .and_(
                (pl.col("lead_play_type").is_null()).or_(
                    pl.col("game_play_number") == last_play_number,
                ),
            )
            .and_(end_team_score_diff > 0),
        )
        .then(1.0)
        .when(
            (pl.col("status_type_completed") == True)
            .and_(
                (pl.col("lead_play_type").is_null()).or_(
                    pl.col("game_play_number") == last_play_number,
                ),
            )
            .and_(end_team_score_diff < 0),
        )
        .then(0.0)
        # left unknown on purpose: not borrowed from a later row past the null boards
        .when(pl.lit(wp_after_raw).is_nan())
        .then(None)
        # A penalty assessed on the kickoff may carry a distinct touchback board
        # before enforcement (401762792). Hand the score to that board first so
        # the yardage is counted only on the penalty. Skip timeouts as above.
        .when(
            kickoff.after_try
            & _next(pl.col("type.text") == "Penalty", pl.col("type.text") == "Timeout")
            & lead_has_board
            & lead_team.is_not_null()
        )
        .then(pl.when(team == lead_team).then(pl.col(lwb)).otherwise(1 - pl.col(lwb)))
        .when(kickoff.after_try)
        .then(kickoff.board)
        # the play that ends a half borrows the next real play's wp_before, past a Timeout
        # row (C-NF-12): 401761665's timeout before overtime is filed to the other team.
        # Keyed on that play's team either way, as cfbfastR does (create_wpa_naive.R
        # wpa_base_nxt_ind / wpa_change_nxt_ind on lead_pos_team2), not on this play's own
        # possession change (R832-6: 401858224's tying field goal kept its team and took
        # the model's 0.476, not 1 - overtime's first wp_before, 0.498).
        .when(
            (pl.col("end_of_half") == True)
            .and_(pl.col("start.pos_team.id") == lead_team)
            .and_(pl.col("type.text") != "Timeout"),
        )
        .then(pl.col(lwb))
        .when(
            (pl.col("end_of_half") == True)
            .and_(pl.col("start.pos_team.id") != lead_team)
            .and_(pl.col("type.text") != "Timeout"),
        )
        .then(1 - pl.col(lwb))
        .when(
            (pl.col("end_of_half") == True)
            .and_(pl.col("start.pos_team_receives_2H_kickoff") == False)
            .and_(pl.col("type.text") == "Timeout"),
        )
        .then(pl.col(wa))
        .when(
            (pl.col("lead_play_type").is_in(["End Period", "End of Half"])).and_(
                pl.col("change_of_pos_team") == False,
            ),
        )
        .then(pl.col(lwb))
        .when(
            (pl.col("lead_play_type").is_in(["End Period", "End of Half"])).and_(
                pl.col("change_of_pos_team") == True,
            ),
        )
        .then(1 - pl.col(lwb))
        # B6: the flip below converts lead_wp_before -- which is stated in the
        # NEXT play's possession perspective -- into this row's perspective. That
        # is only a conversion when the next play really is the other team's
        # possession. It usually is: on a punt or a turnover, lead_pos_team is the
        # end possession team, so 1 - lead_wp_before is correct, and 97.0% of the
        # 36,591 rows reaching this branch across 2022-24 are that case.
        #
        # The other 2.4% (867 rows) have lead_pos_team == start.pos_team.id -- the
        # next row belongs to the SAME possession this row started with, so
        # lead_wp_before is already in this row's perspective and flipping it
        # returns the complement. A penalty on a kickoff that forces a re-kick is
        # the clearest generator: the re-kick row carries the kicking team again,
        # and 30.6% of re-kick kickoff penalties came out flipped against 0.25% of
        # the rest. Punts (390) and missed field goals (94) dominate by count.
        #
        # Left uncorrected these are not small errors. 515 of the 867 published a
        # |WPA| above 0.5 -- wp 0.020 -> 0.982 on an unsportsmanlike-conduct flag --
        # and the subset's mean WPA sat at +0.145 where WPA should center on zero.
        # Taking lead_wp_before unflipped leaves 6 above 0.5 and a mean of +0.011.
        #
        # Scoring plays follow the same rule (the NFL twin in nfl/ep_wp.py already
        # does). They used to take lead_wp_before unflipped, which only holds when
        # the next row is the start team's: the kickoff after a defensive touchdown.
        # After a defensive two-point conversion the TD team kicks off, so the next
        # row is the returner's; in 401858228 that published wp 0.999 -> 0.003 on a
        # 24 -> 22 point lead. A safety's free kick and a defensive score's own try
        # row are the same case: on a 311-game sample the 23 such rows (12 of them
        # safeties) went from mean |WPA| 0.72, 16 above 0.5, to 0.05 and none.
        .when(
            (pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).and_(
                lead_team == pl.col("start.pos_team.id"),
            ),
        )
        .then(pl.col(lwb))
        .when(pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
        .then(1 - pl.col(lwb))
        # ACC-0222: every other play hands over too, as the NFL does (nflfastR: wpa = lead wp - wp).
        # The model's own end state read ESPN's end block, which on 9-13% of plays is not the next
        # snap's start (spot, clock, a dead-ball row between), so per-game WPA summed to the result
        # only on average. The next real play's board, restated for this play's team, makes it telescope.
        .when(lead_has_board & lead_team.is_not_null() & team.is_not_null() & lead_same_stretch)
        .then(pl.when(lead_team == team).then(pl.col(lwb)).otherwise(1 - pl.col(lwb)))
        .otherwise(pl.col(wa))
        .alias(wa),
    )


def _finish_wp(play_df: pl.DataFrame, suffix: str, wp_after_raw: np.ndarray) -> pl.DataFrame:
    """Resolve a missing live end state, then map team probabilities and value added."""
    wb = f"wp_before{suffix}"
    wa = f"wp_after{suffix}"
    lwb = f"lead_wp_before{suffix}"
    dwa = f"def_wp_after{suffix}"
    hwa = f"home_wp_after{suffix}"
    awa = f"away_wp_after{suffix}"
    wpa = f"wpa{suffix}"
    return (
        play_df.with_columns(
            # B14: the most recent play of a game IN PROGRESS. Every possession-change
            # branch above borrows the NEXT play's wp_before, and the last row of a
            # live game has no next play yet, so wp_after -- and with it wpa and the
            # home/away exports -- came out null and rendered as 0.0% on the site,
            # on exactly the row people are looking at ("4th & 1, turnover on downs:
            # WP after 0.0%, WPA 0.0%"). The game-ender branches do not apply; the
            # game is not complete.
            #
            # The raw end-state prediction is NOT usable here as it stands. Its
            # features are end-perspective except end.pos_score_diff, which is the
            # START team's, so on a possession change the model scores an
            # inconsistent row -- measured against the lead-derived value on six
            # games across 2005-2026, raw and its complement both miss by 0.15-0.79.
            # Restating the score differential as -end.pos_score_diff makes the row
            # consistent, and the complement of THAT lands within 0.001-0.03 on
            # ordinary turnovers (the residual misses are Timeouts and re-kick
            # penalties, where the lead-derived value is the questionable side).
            # Rows with no possession change keep the raw value, as .otherwise does.
            pl.when(
                pl.col(wa)
                .is_null()
                .and_(pl.col(lwb).is_null())
                .and_(pl.col("status_type_completed") != True)
                .and_(pl.col(f"_wa_flip{suffix}").is_not_null())
                .and_(pl.lit(wp_after_raw).is_not_nan()),  # a shootout attempt left unknown stays unknown
            )
            .then(
                pl.when(pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
                .then(1 - pl.col(f"_wa_flip{suffix}"))
                .otherwise(pl.col(f"_wa_raw{suffix}")),
            )
            .otherwise(pl.col(wa))
            .alias(wa),
        )
        .drop([f"_wa_raw{suffix}", f"_wa_flip{suffix}"])
        .with_columns(
            (1 - pl.col(wa)).alias(dwa),
        )
        .with_columns(
            # B7: wp_after is stated in the START-possession team's perspective, so the
            # home/away split must key off start.pos_team.id. It keyed off
            # end.pos_team.id -- the same team on most plays, the OTHER team on every
            # possession change -- so home_wp_after and away_wp_after came out
            # complemented on exactly those rows.
            #
            # Measured against the identity that home WP at the end of a play equals
            # home WP at the start of the next, over published 2023-24:
            #
            #   group                       n         end-map   start-map
            #   possession unchanged        289,741    0.0061     0.0061   (same team)
            #   changed + non-scoring        24,332    0.6797     0.0099
            #   changed + scoring               654    0.6131     0.1475
            #   changed + onside kick            11    0.6824     0.1271
            #   end of half                   1,859    0.0929     0.0072
            #
            # 17,125 of the 24,332 possession-change non-scoring rows were off by more
            # than 0.5. wpa never showed it: that is wp_after minus wp_before, and both
            # sit in the same perspective, so the error cancels there and surfaces only
            # in the home/away exports.
            pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col(wa))
            .otherwise(pl.col(dwa))
            .alias(hwa),
            pl.when(pl.col("start.pos_team.id") != pl.col("homeTeamId"))
            .then(pl.col(wa))
            .otherwise(pl.col(dwa))
            .alias(awa),
        )
        .with_columns(
            (pl.col(wa) - pl.col(wb)).alias(wpa),
        )
    )


def _apply_wp_derivation(
    play_df: pl.DataFrame,
    wp_before_raw: np.ndarray,
    wp_touchback_raw: np.ndarray,
    wp_after_raw: np.ndarray,
    suffix: str = "",
    wp_after_flip_raw: np.ndarray | None = None,
) -> pl.DataFrame:
    """Apply the win-probability game-logic derivation to a set of raw model
    predictions, writing suffixed output columns. With ``suffix=""`` this emits
    the canonical ``wp_before`` / ``wp_after`` / ``wpa`` (+ home/away/def) columns;
    with ``suffix="_naive"`` it emits the spread-free analogues. The adjustment
    chain (kickoff touchback, end-of-half, change-of-possession, end-of-game) is
    model-independent, so spread and naive share it verbatim.
    """
    wb = f"wp_before{suffix}"
    wt = f"wp_touchback{suffix}"
    wa = f"wp_after{suffix}"
    attempt = _try_handoff(play_df, suffix)
    kickoff = _kickoff_handoff(play_df, suffix)
    lead = _next_play(play_df, suffix)

    return (
        play_df.with_columns(
            # NaN = a value deliberately left unknown (_ot_shootout_state_wp's impossible scores)
            pl.lit(wp_before_raw).fill_nan(None).alias(wb),
            pl.lit(wp_touchback_raw).alias(wt),
            pl.lit(wp_after_raw).fill_nan(None).alias(wa),
            # kept aside: the model's own end-state WP, for the one row that has no
            # next play to borrow from (B14 below)
            pl.lit(wp_after_raw).fill_nan(None).alias(f"_wa_raw{suffix}"),
            pl.lit(wp_after_flip_raw if wp_after_flip_raw is not None else wp_after_raw).alias(f"_wa_flip{suffix}"),
        )
        .pipe(_before_snap, suffix, attempt, kickoff, lead)
        .pipe(_after_snap, suffix, wp_after_raw, attempt.before_try, kickoff, lead)
        .pipe(_finish_wp, suffix, wp_after_raw)
    )
