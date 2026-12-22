"""CFB end-state repair on a single game in play order, before EPA scoring."""

from __future__ import annotations

from collections.abc import Callable

import polars as pl

from sportsdataverse.cfb.model_vars import kickoff_vec


def _in_same_half(other: Callable[[str], pl.Expr]) -> pl.Expr:
    """The row ``other`` reads is in this row's period, or both are in the same half of regulation (never null).

    Needs ``period.number`` and ``half``. ``half`` is 2 for every period from the third on, so both rows must be in
    regulation for the half to count: Q4 and an overtime period are not one half (R905-2), and an overtime period
    hands the ball back to the team that just had it.
    """
    return (
        (other("period.number") == pl.col("period.number"))
        | ((pl.col("period.number") < 5) & (other("period.number") < 5) & (other("half") == pl.col("half")))
    ).fill_null(False)


def repair_missing_end(plays: pl.DataFrame, next_play: Callable[[str], pl.Expr]) -> pl.DataFrame:
    """Resolve missing field position and the all-zero down/distance case.

    Start distance must already be repaired. A timeout can still carry stale
    coordinates, so use the same next-snap lookup for all four inputs. In
    particular, the zeroed down and distance can be filled independently.
    """
    zero = (pl.col("end_state_missing") == True) & (pl.col("end.down") == 0) & (pl.col("end.distance") == 0)
    same_team = next_play("start.pos_team.id") == pl.col("end.pos_team.id")
    return plays.with_columns(
        pl.when((pl.col("end_state_missing") == True) & same_team)
        .then(next_play("start.yardsToEndzone"))
        .otherwise(pl.col("end.yardsToEndzone"))
        .alias("end.yardsToEndzone"),
        *[
            pl.when(zero & next_play(f"start.{key}").is_not_null())
            .then(next_play(f"start.{key}"))
            .otherwise(pl.col(f"end.{key}"))
            .alias(f"end.{key}")
            for key in ("down", "distance")
        ],
    )


def repair_mirrored_end(plays: pl.DataFrame, mirror_next: Callable[[str], pl.Expr]) -> pl.DataFrame:
    """Flip a present end spot only when the next start proves an exact mirror."""
    return plays.with_columns(
        # B3 part (c): the same repair for end states that are PRESENT but
        # mirrored. ESPN sometimes reports end.yardsToEndzone from the wrong
        # side of the field while its own end.yardLine and the next play's
        # start agree with each other -- e.g. game 401868040, "pass complete
        # ... for 34 yards to the VIL05" carries end.yardLine=5 with
        # end.yardsToEndzone=95. Part (b) cannot catch it because the end
        # state is not missing, and there is no same-row test that can:
        # yardsToEndzone equals yardLine on roughly half of plays and its
        # complement on the other half, depending which side of the fifty the
        # ball is on, so the pair alone proves nothing.
        #
        # Fed to the EP model, 95 scores the offense as if it were backed up
        # on its own 5 instead of at the goal line. That one input cost the
        # play about 6 points of EP, and the following play -- a penalty,
        # whose EPA deliberately folds in EP_between, the discontinuity since
        # the previous play ended -- inherited the whole error as a +6.45 EPA.
        #
        # The trigger is deliberately narrow. Possession must be unchanged
        # across the pair, so the two values describe the same ball; the value
        # must be the EXACT complement of the next start, which is the flip
        # signature (375 pairs in the captured corpus disagree at all, only 54
        # are mirrored); and the play must not be a kick or carry a penalty of
        # its own, since both legitimately move the ball between snaps. A
        # penalty on the NEXT play is fine -- it is enforced from that play's
        # own result and cannot move its starting spot.
        #
        # EX-3.4-a: "next" is the next real play when only administrative rows (a
        # Timeout, an End Period) sit in between, in the same period or regulation
        # half, and that play starts where this one's statYardage ends it
        # (``_mirror_next``). An End Period row repeats the previous play's START, so
        # the mirror test read the wrong spot: 401856797's Q3-closing "rush for 4 yards
        # gain to the CIN01" kept end.yardsToEndzone 99 (EPA -4.62) though Q4 opens
        # 2nd & 1 at 1.
        pl.when(
            (pl.col("end.yardsToEndzone").is_null() == False)
            .and_(mirror_next("start.yardsToEndzone").is_null() == False)
            .and_(mirror_next("start.pos_team.id") == pl.col("end.pos_team.id"))
            .and_(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
            .and_(pl.col("type.text").is_in(kickoff_vec) == False)
            .and_(
                # Era vocabulary again: "field goal" is the 2004-2013 spelling and
                # modern text writes "23 yd FG GOOD", while the extra point moved
                # from its own "extra point" wording into the scoring play's
                # trailing "(Kicker Name Kick)". Without the modern forms this
                # exclusion let part (c) rewrite the end state of made field goals
                # and PATs -- 4 rows across 2014-2022, none before 2014.
                pl.col("text").str.contains(
                    r"(?i)kickoff|punt|field goal|extra point|touchback|kick attempt"
                    r"|\bFG\b|\bPAT\b|\(.*\bkick\b.*\)"
                )
                == False
            )
            # Part (c) once excluded rows carrying a penalty, on the reasoning
            # that a flag legitimately moves the ball between snaps. That
            # reasoning guards a DISAGREEMENT between end and next start; it
            # does not touch the EXACT-COMPLEMENT test, which with possession
            # unchanged is the mirror signature whether or not a flag was
            # thrown -- end and next start describe the same ball either way.
            # Measured with possession continuing into the next real play:
            # 2024 has 1 such scrimmage-penalty row, 2025 has 229 of 2,045
            # (11.2%), and the 362-game validation surfaced them as
            # counterfactual sign disagreements ("Personal Foul 11 yard from
            # NEV21 to NEV1" stored as 90). Kicks stay excluded; their end
            # states are parts (d) and (e).
            .and_(pl.col("end.yardsToEndzone") != mirror_next("start.yardsToEndzone"))
            .and_(
                pl.col("end.yardsToEndzone") == (pl.lit(100) - mirror_next("start.yardsToEndzone")),
            ),
        )
        .then(mirror_next("start.yardsToEndzone"))
        .otherwise(pl.col("end.yardsToEndzone"))
        .alias("end.yardsToEndzone"),
    )
