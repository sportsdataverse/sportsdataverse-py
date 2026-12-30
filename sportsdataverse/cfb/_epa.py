"""CFB expected-points features and game-rule adjustments.

Each stage preserves one row per play of a single game in verified play
order. Field positions are yards to the goal, time is seconds in the half
and scores are points from the possession team's perspective. The season is
the football season (including its January postseason), not calendar year.
Never sort or filter between preparing features and attaching predictions.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb.model_vars import (
    cfb_touchback_yardline_expr,
    defense_score_vec,
    end_change_vec,
    kickoff_turnovers,
    kickoff_vec,
    offense_score_vec,
)
from sportsdataverse.football.attribution import _SCORED_OR_TWO_POINT_RUSH
from sportsdataverse.football.box import _first_down_created

#: Standalone try rows. Their start state is a placeholder -- the touchdown's own snap
#: (2nd and 3 at the 3) or down 0 at the 0 or the 100 -- which neither model can score:
#: EP_start is pinned to 0.92 and wp_before is handed over from the touchdown.
_TRY_TYPES = (
    "Extra Point Good",
    "Extra Point Missed",
    "Two-Point Conversion Good",
    "Two-Point Conversion Missed",
    "Two Point Pass",
    "Two Point Rush",
    "Blocked PAT",
    # the defense returning the try for two is still a try: without this the model scored
    # the kicking team's snap from the 3 as first-and-goal (EP ~5.7) and the -2 EP_end made
    # it EPA ~-7.7
    "Defensive 2pt Conversion",
)
#: Clock-stoppage rows: not plays, and they carry no game state of their own. The markers
#: ESPN files ("End Period", "End of Half", "End of Game", "End of Regulation", "Coin Toss")
#: are dropped in __add_downs_data, the untyped ones (_UNTYPED_ADMIN_RE) before the plays
#: are ordered; the EP chain treats the two as stoppages wherever one is left.
_CLOCK_STOPPAGES = ("Timeout", "End Period")


def _penalty_before_try() -> pl.Expr:
    """A penalty walked off between a touchdown and its try: the next row that is not a clock
    stoppage is a try. 2004-13, where the try is its own row ("TD, Penalty, Extra Point
    Good": ~130 rows 2004-06, ~725 2007-13, 2 since); with the clock stoppages, the only
    rows ESPN files there. It is dead-ball: the try's value is pinned whatever the spot.
    """
    t = pl.col("type.text")
    nxt = pl.when(t.is_in(_CLOCK_STOPPAGES)).then(None).otherwise(t).backward_fill().shift(-1)
    return ((t == "Penalty") & nxt.is_in(_TRY_TYPES)).fill_null(False)


#: The text of a try's attempt: "pass attempt failed", "kick attempt good", "two-point conversion pass attempt".
#: "kick attempt good" is the fixtures' penalty-typed PAT (401112489); no fixture words one "extra point" or "PAT",
#: so those are left out.
_TRY_ATTEMPT_TEXT = (
    r"(?i)\b(?:(?:pass|rush|run|kick) attempt (?:failed|successful|good)|two[- ]point (?:\w+ )?conversion)"
)


def _penalty_typed_try() -> pl.Expr:
    """A try ESPN typed "Penalty": the row right after a touchdown (clock stoppages skipped) whose
    text names the attempt (400869817, overtime 2017: "Fourcade, Chase pass attempt failed
    (intercepted), PENALTY USA offside defense ..."). Its state is the try's spot (1st and 3 at the 3),
    so without the pin it read as a snap and counted the try a second time. Every overtime
    period, the two-point shootout included; regulation is left as it was.
    """
    t = pl.col("type.text")
    prev = pl.when(t.is_in(_CLOCK_STOPPAGES)).then(None).otherwise(t).forward_fill().shift(1)
    attempt = pl.col("text").str.contains(_TRY_ATTEMPT_TEXT)
    return ((pl.col("period") >= 5) & (t == "Penalty") & prev.str.contains("Touchdown") & attempt).fill_null(False)


def prepare_start(play_df: pl.DataFrame) -> pl.DataFrame:
    """Normalize kickoff states and retain a separate touchback yard line."""
    # B5 (0.36-live): a penalty row sitting BETWEEN a scoring play and the ensuing
    # kickoff (the 2024 USC/LSU edge) inherits the prior play's field position and
    # earns a large spurious EPA/WPA. Flag it and give it the kickoff-touchback
    # treatment below. The flag is positional: a Penalty row after a scoring play
    # and before a kickoff. It used to also require a score change on the row, which
    # a Penalty row shows only when ESPN's score on it is one row stale (0-7 between
    # a 7-7 touchdown and a 7-7 kickoff), a glitch the score repair now removes: in
    # a 345-game 2004-2026 sample the old test flagged 31 of the 42 such rows before
    # the repair and none after (mean |EPA| 2.2, max 8.0 on the unflagged), and
    # flagged 6 extra-point rows that merely mention a penalty. Timeouts and
    # extra-point rows are not Penalty rows and stay out.
    kind = pl.col("type.text")
    kick = pl.col("kickoff_play") == True
    adjacent = _SCORED_OR_TWO_POINT_RUSH.shift(1) & kick.shift(-1)
    # A second flag or a timeout can separate the foul from the score or
    # kick (400945252, 401013188). Only extend this to clear kickoff spots,
    # never the same sequence on a try at the three.
    if {"period", "text"} <= set(play_df.columns):
        period = pl.col("period")
        gap = kind.is_in(["Penalty", "Timeout"])
        additional = (
            (gap.shift(1) & _SCORED_OR_TWO_POINT_RUSH.shift(2) & kick.shift(-1))
            & (period.shift(2) == period)
            & (period.shift(1) == period)
            & (period.shift(-1) == period)
        ) | (
            (gap.shift(-1) & _SCORED_OR_TWO_POINT_RUSH.shift(1) & kick.shift(-2))
            & (period.shift(-2) == period)
            & (period.shift(1) == period)
            & (period.shift(-1) == period)
        )
        adjacent |= (
            additional
            & pl.col("start.yardsToEndzone").is_between(50, 99)
            & pl.col("text").str.contains(r"(?i)\bpenalty\b")
            & ~pl.col("text").str.contains(r"(?i)\b(?:attempt|kickoff|conversion)\b")
        )
    play_df = play_df.with_columns(penalty_assessed_on_kickoff=(adjacent & (kind == "Penalty")).fill_null(False))
    # treat the flagged penalty like a kickoff for the start-state substitution
    kick_mask = (pl.col("type.text").is_in(kickoff_vec)).or_(pl.col("penalty_assessed_on_kickoff") == True)
    return (
        play_df.with_columns(
            down=pl.when(kick_mask).then(1).otherwise(pl.col("start.down")),
            down_1=pl.when(kick_mask).then(True).otherwise(pl.col("down_1")),
            down_2=pl.when(kick_mask).then(False).otherwise(pl.col("down_2")),
            down_3=pl.when(kick_mask).then(False).otherwise(pl.col("down_3")),
            down_4=pl.when(kick_mask).then(False).otherwise(pl.col("down_4")),
            distance=pl.when(kick_mask).then(10).otherwise(pl.col("start.distance")),
        )
        .with_columns(
            pl.when(kick_mask).then(1).otherwise(pl.col("start.down")).alias("start.down"),
            pl.when(kick_mask).then(10).otherwise(pl.col("start.distance")).alias("start.distance"),
            pl.lit(99).alias("start.yardsToEndzone.touchback"),
        )
        .with_columns(
            pl.when(kick_mask)
            .then(cfb_touchback_yardline_expr(pl.col("season")))
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone.touchback"),
        )
        .with_columns(
            # B5: the flagged penalty's REAL start yardline is replaced by the
            # touchback yardline so EP_start / wp_before reflect the ensuing
            # kickoff, not the prior scoring play's field position. (Kickoffs keep
            # their real start yardline; only EP_start_touchback uses the 75/80.)
            pl.when(pl.col("penalty_assessed_on_kickoff") == True)
            .then(pl.col("start.yardsToEndzone.touchback"))
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone"),
        )
    )


def prepare_penalty(play_df: pl.DataFrame) -> pl.DataFrame:
    """Build a no-flag end state. Only rows marked _cf_ok may use its prediction."""
    # B11: the counterfactual end state for an ACCEPTED penalty on a scrimmage
    # play that STANDS -- where the play would have ended had there been no flag.
    # The penalty's own effect is then EP(actual end) - EP(counterfactual end),
    # which is what EPA_penalty is meant to isolate and what the play-level EPA
    # cannot, since that folds the play and the flag together.
    #
    # What the fields mean here, each verified on 2024 rather than assumed:
    #   - end.yardsToEndzone INCLUDES the enforcement on these rows (78% of
    #     rushes equal yds_rushed +/- the penalty), so it is the actual end.
    #   - yds_rushed / yds_receiving / yds_sacked are the PLAY's own yardage;
    #     statYardage is the NET and is not usable for this.
    #   - the counterfactual is start - play_yards, NOT end + penalty_yards_net.
    #     The two agree on a tack-on enforcement and disagree on a spot-of-foul
    #     one: a 22-yard run with offensive holding ends at start+3, and the
    #     flag's true cost is the 22 yards plus 10, not 10.
    #   - the model reads these eight columns by name, and the published
    #     end.* values ARE the model inputs (instrumented: 181/181 rows of the
    #     end call match the emitted frame), so the same frame is safe to build
    #     the counterfactual features from. down_*_end are NOT derived from
    #     end.down -- B5 resets the feature flags independently -- so the
    #     counterfactual flags are built from scratch below, never from end.down.
    #
    # Scope, deliberately narrow: rush, completion, incompletion and sack only;
    # accepted (not declined, not offsetting); not a no-play (those need no
    # counterfactual -- the start state is it); not a standalone "Penalty" row
    # (a dead-ball foul with no snap, same reason); not a scoring play, a
    # turnover, or an end-of-half row; and not a fourth-down non-conversion,
    # whose counterfactual is the other team's ball. Kicks and returns are out
    # -- their end states are the subject of parts (b)-(e) and not yet safe
    # to build on. Everything outside scope is null, not guessed.
    _cf_scope = (
        (pl.col("penalty_flag") == True)
        .and_(pl.col("penalty_no_play") == False)
        .and_(pl.col("penalty_declined") == False)
        .and_(pl.col("penalty_offset") == False)
        .and_(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]) == False)
        .and_((pl.col("rush") == True).or_(pl.col("pass") == True))
        .and_(_SCORED_OR_TWO_POINT_RUSH.not_())
        .and_(pl.col("is_turnover") != True)
        .and_(pl.col("end_of_half") != True)
        .and_(pl.col("start.yardsToEndzone").is_not_null())
        .and_(pl.col("start.distance").is_not_null())
        .and_(pl.col("start.down").is_not_null())
    )

    def _own(c: str) -> pl.Expr:  # the play's own gain, kept by _credit_to_spot_of_foul
        return pl.col(c) if c in play_df.columns else pl.lit(None, dtype=pl.Float64)

    _play_yards = (
        pl.when(pl.col("sack") == True)
        .then(pl.col("yds_sacked"))
        .when(pl.col("rush") == True)
        .then(pl.coalesce(_own("_yds_rushed_play"), pl.col("yds_rushed")))
        .when(pl.col("completion") == True)
        .then(pl.coalesce(_own("_yds_receiving_play"), pl.col("yds_receiving")))
        .when(pl.col("pass") == True)
        .then(pl.lit(0))
        .otherwise(None)
    )
    play_df = play_df.with_columns(_cf_play_yards=_play_yards.cast(pl.Float64))
    play_df = play_df.with_columns(
        _cf_converted=(pl.col("_cf_play_yards") >= pl.col("start.distance")),
        _cf_y2ez=(pl.col("start.yardsToEndzone") - pl.col("_cf_play_yards")).clip(1, 99),
    )
    return play_df.with_columns(
        # a fourth-down play that did not convert would have been the other
        # team's ball: out of scope rather than modeled
        _cf_ok=_cf_scope.and_(pl.col("_cf_play_yards").is_not_null()).and_(
            (pl.col("_cf_converted") == True).or_(pl.col("start.down") < 4),
        ),
        _cf_down=pl.when(pl.col("_cf_converted") == True).then(1).otherwise(pl.col("start.down") + 1),
        _cf_distance=pl.when(pl.col("_cf_converted") == True)
        .then(pl.min_horizontal(pl.lit(10.0), pl.col("_cf_y2ez")))
        .otherwise(pl.col("start.distance") - pl.col("_cf_play_yards")),
    )


def penalty_features(play_df: pl.DataFrame) -> pl.DataFrame:
    """Match the eight-column end-state model order for the no-flag scenario."""
    return play_df.select(
        pl.col("end.TimeSecsRem"),
        pl.col("_cf_y2ez"),
        pl.col("_cf_distance"),
        (pl.col("_cf_down") == 1).alias("_cf_d1"),
        (pl.col("_cf_down") == 2).alias("_cf_d2"),
        (pl.col("_cf_down") == 3).alias("_cf_d3"),
        (pl.col("_cf_down") == 4).alias("_cf_d4"),
        pl.col("pos_score_diff_end"),
    )


def _folded_two_point_attempt(play_df: pl.DataFrame) -> tuple[pl.Expr, pl.Expr]:
    """Identify a successful or failed two-point try included on a TD row."""
    # The two-point try folded into a touchdown row: ESPN's structured result
    # (``two_point_conv_result``, from pointAfterAttempt) where the text names none --
    # "LJ Martin run for 9 yds for a TD (Jake Retzlaff intercepted)", "Dylan McDuffie 1 Yd
    # Run" -- else those rows fell through to the 6.92 unknown. A text "failed" still wins:
    # in the 6 rows where it disagrees with a value-2 pointAfterAttempt ("Two-Point Run
    # Conversion Failed", 2019-26), ESPN's score moved by 6.
    _lower = pl.col("text").str.to_lowercase()
    # The text names a two-point try: "(X pass to Y for Two-Point Conversion)", "(Two-Point
    # Conversion Failed)" (2014-26), and 2014's "(Two pt pass, X pass to Y GOOD)" / "(Two
    # pt rush, X GOOD)" (37 rows, all good; ESPN's score +8), which name no "conversion"
    # and took the 6.92 unknown. Not a bare "2 pt": 400547980's "PAT blocked, returned by
    # defense for 2 pt conv" is the defense's two.
    two_pt_named = _lower.str.contains(r"(?i)conversion|(?:two|2) pt (?:pass|rush)")
    two_pt_failed = two_pt_named.and_(_lower.str.contains(r"(?i)failed"))
    two_pt_good = two_pt_named.and_(_lower.str.contains(r"(?i)failed") == False)
    # The 2025+ vendor template trails the try after the touchdown's clock, penalty re-tries
    # and all: "... TOUCHDOWN, clock 13:34 #13 S.Robertson pass attempt failed PENALTY CIN
    # Pass Interference ... NO PLAY #23 M.Turner rush attempt Successful". The last attempt
    # is the one that stood; a review's "(Original Play: ... rush attempt failed)" is not an
    # attempt. It names no "conversion", and on 29 rows pointAfterAttempt is "NA"/0, so they
    # took the 6.92 unknown (ESPN's score +6). Where the text has such an attempt it decides
    # (it agrees with every two-point pointAfterAttempt in 2025-26). 2007-13 old-NCAA
    # touchdowns carry the same words ("... for a TOUCHDOWN. Rush attempt failed.", 2 rows).
    _last_attempt = (
        _lower.str.replace_all(r"\(original play:[^)]*\)", "")
        .str.extract_all(r"(?:pass|rush) attempt (?:failed|successful)")
        .list.last()
    )
    two_pt_failed = (
        pl.when(_last_attempt.is_not_null()).then(_last_attempt.str.ends_with("failed")).otherwise(two_pt_failed)
    )
    two_pt_good = (
        pl.when(_last_attempt.is_not_null()).then(_last_attempt.str.ends_with("successful")).otherwise(two_pt_good)
    )
    if "two_point_conv_result" in play_df.columns:
        two_pt_failed = (pl.col("two_point_conv_result") == "failure").fill_null(False).or_(two_pt_failed)
        two_pt_good = (
            (pl.col("two_point_conv_result") == "success").fill_null(False).or_(two_pt_good).and_(two_pt_failed.not_())
        )
        # Where the scoreboard settled the result (an 8 or 6, __add_play_category_flags), the
        # result decides, not a text "failed" (sportsdataverse-py#1636).
        _settled = pl.col("pos_score_pts").abs().is_in([6, 8]) & pl.col("two_point_conv_result").is_not_null()
        two_pt_failed = pl.when(_settled).then(pl.col("two_point_conv_result") == "failure").otherwise(two_pt_failed)
        two_pt_good = pl.when(_settled).then(pl.col("two_point_conv_result") == "success").otherwise(two_pt_good)
    return two_pt_good, two_pt_failed


def _touchdown_with_kick() -> pl.Expr:
    """Credit six for a miss, seven for a make, or the expected try value if unknown."""
    # Use the parsed miss flag first. The legacy "(Name KICK)" form and the 2025+
    # "#96 C.Hawkins kick attempt good" vendor form both indicate a made kick.
    return (
        pl.when((pl.col("xp_attempt") == True) & (pl.col("xp_made") == False))
        .then(6.0)
        .when(pl.col("text").str.to_lowercase().str.contains(r"kick\)") | (pl.col("xp_made") == True))
        .then(7.0)
        .otherwise(6.92)
    )


def _defensive_points(two_pt_good: pl.Expr, two_pt_failed: pl.Expr) -> pl.Expr:
    """Points credited to the defense on a safety or a touchdown with its folded try."""
    return (
        pl.when(pl.col("text").str.to_lowercase().str.contains(r"(?i)safety"))
        .then(2.0)
        .when(two_pt_good)
        .then(8.0)
        .when(two_pt_failed)
        .then(6.0)
        .otherwise(_touchdown_with_kick())
    )


def _offensive_points(two_pt_good: pl.Expr, two_pt_failed: pl.Expr) -> pl.Expr:
    """Net points for the offense, including a folded defensive return worth two."""
    kind = pl.col("type.text").str.to_lowercase()
    return (
        pl.when(pl.col("defensive_two_point_conv") == True)
        .then(4.0)  # Touchdown less the defensive return.
        .when(two_pt_failed)
        .then(6.0)
        .when(two_pt_good)
        .then(8.0)
        .when(kind.str.contains(r"(?i)field goal") & kind.str.contains(r"(?i)good"))
        .then(3.0)
        .otherwise(_touchdown_with_kick())
    )


def lost_scrimmage_fumble() -> pl.Expr:
    """A run or pass the offense fumbled to the other team, still typed as the run or the pass.

    ESPN's own type hands the ball over ("Fumble Recovery (Opponent)") except on fourth down: "Taylor
    Martinez rush for 1 yard, fumbled, recovered by Wyom" on 4th & 1 stays a Rush (332430158262), and
    its end was valued as if the offense had kept the ball. 472 released rows, 2004 to 2026, 111 of them
    not already a turnover on downs.
    """
    return (
        (pl.col("fumble_lost") == True)
        & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
        & (pl.col("scoringPlay") == False)
        & (pl.col("punt") == False)
        & (pl.col("kickoff_play") == False)
        & ~pl.col("type.text").is_in(end_change_vec)
    ).fill_null(False)


def turn_lost_fumble_margin(play_df: pl.DataFrame) -> pl.DataFrame:
    """Sign the end margin for the team that has the ball, as the play types that hand it over already are."""
    return play_df.with_columns(
        pl.when(lost_scrimmage_fumble() & ~pl.col("downs_turnover"))
        # no score on the play, so the margin is the one it started with (a running score that jumps is turned already)
        .then(-1 * pl.col("pos_score_diff_start"))
        .otherwise(pl.col("pos_score_diff_end"))
        .alias("pos_score_diff_end"),
    )


def _realize_scores(play_df: pl.DataFrame, ot_rows: pl.Expr) -> pl.DataFrame:
    """Replace field-position estimates with points realized or conceded on this play."""
    two_pt_good, two_pt_failed = _folded_two_point_attempt(play_df)
    return play_df.with_columns(
        EP_start=pl.when(
            pl.col("type.text").is_in(_TRY_TYPES),
        )
        .then(0.92)
        .otherwise(pl.col("EP_start")),
    ).with_columns(
        # End of Half
        EP_end=pl.when(
            (pl.col("type.text").str.to_lowercase().str.contains(r"end of game")).or_(
                pl.col("type.text").str.to_lowercase().str.contains(r"end of half"),
            ),
        )
        .then(0)
        # Defensive 2pt Conversion
        .when(pl.col("type.text").is_in(["Defensive 2pt Conversion"]))
        .then(-2)
        # EP is reported from the team in possession at the start of the play.
        .when(pl.col("type.text").is_in(defense_score_vec))
        .then(-_defensive_points(two_pt_good, two_pt_failed))
        .when(pl.col("type.text").is_in(offense_score_vec))
        .then(_offensive_points(two_pt_good, two_pt_failed))
        # Extra Point Good
        .when(pl.col("type.text").is_in(["Extra Point Good"]))
        .then(1)
        # Extra Point Missed
        .when(pl.col("type.text").is_in(["Extra Point Missed"]))
        .then(0)
        # Two-Point Conversion Good
        .when(pl.col("type.text").is_in(["Two-Point Conversion Good"]))
        .then(2)
        # Two-Point Conversion Missed
        .when(pl.col("type.text").is_in(["Two-Point Conversion Missed"]))
        .then(0)
        # Two Point Pass/Rush Missed: 2004-06 "2 point pass from X to Y is no good", and
        # 2019-26 overtime-shootout attempts "Two-Point Conversion failed" / "#1 X pass
        # attempt failed" (14 rows, which read as good and realized 2). A shootout row
        # with no text is read from ESPN's scoringPlay.
        .when(
            (pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"])).and_(
                pl.col("text").str.contains(r"(?i)no good|failed").fill_null(pl.col("scoringPlay") != True),
            ),
        )
        .then(0)
        # Two Point Pass/Rush Good
        .when(pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"]))
        .then(2)
        # Blocked PAT
        .when(pl.col("type.text").is_in(["Blocked PAT"]))
        .then(0)
        # Flips for Turnovers that aren't kickoffs. In overtime the possession is over at 0: the other
        # team starts its own from the 25 (or the game is over), never from where this play ended.
        .when(
            (
                pl.col("type.text").is_in(end_change_vec) | (pl.col("downs_turnover") == True) | lost_scrimmage_fumble()
            ).and_(
                pl.col("type.text").is_in(kickoff_vec) == False,
            ),
        )
        .then(pl.when(ot_rows).then(0.0).otherwise(pl.col("EP_end") * -1))
        # Flips for Turnovers that are kickoffs
        .when(pl.col("type.text").is_in(kickoff_turnovers))
        .then(pl.col("EP_end") * -1)
        # Onside kicks
        .when((pl.col("kickoff_onside") == True).and_(pl.col("change_of_pos_team") == True))
        .then(pl.col("EP_end") * -1)
        .otherwise(pl.col("EP_end")),
    )


def _settle_tries_and_half_ends(play_df: pl.DataFrame) -> pl.DataFrame:
    """Zero a spent possession and prevent previously scored tries from earning points twice."""

    def _prev_play(col: str) -> pl.Expr:
        # ``col`` on the last row before this one that is not a clock stoppage
        return (
            pl.when(pl.col("type.text").is_in(_CLOCK_STOPPAGES))
            .then(None)
            .otherwise(pl.col(col))
            .forward_fill()
            .shift(1)
        )

    return play_df.with_columns(
        # Nothing follows a play that ends the half (or the game, or regulation before
        # overtime) without a score: the possession is worth 0, as EPA = -EP_start
        # below already books it and as cfbfastR / nflfastR do. EP_end was the model at
        # 0:00 on the 1 (about -0.4), which disagreed with the row's own EPA.
        EP_end=pl.when(
            (pl.col("end_of_half") == True)
            & (_SCORED_OR_TWO_POINT_RUSH.not_())
            # scores_vec leaves out the kickoff return touchdowns, which score by type
            & ~pl.col("type.text").is_in([*_TRY_TYPES, "Timeout", *offense_score_vec, *defense_score_vec])
        )
        .then(0.0)
        .otherwise(pl.col("EP_end")),
    ).with_columns(
        # A try row that repeats a try already realized realizes nothing (EPA 0):
        # the row right after a touchdown whose EP_end already carries its try
        # (2007-13: "... for a TOUCHDOWN. Two-point conversion attempt, Ben Olson
        # pass FAILED." then the same text again as its own row, 272720204; or a
        # two ruled good twice, 282432641), and a try row with no text at all (a
        # 2007-13 phantom: 293182305's second "2pt Conversion" after the real one,
        # ~200 "Extra Point Good/Missed" rows ESPN scored 0). Not a defensive two:
        # that is its own event after a folded "(X PAT BLOCKED)". Not an overtime
        # shootout attempt ("Two Point Pass|Rush", 2019-26) either: in play order
        # the first one follows the last overtime touchdown, but it is a new try.
        # A penalty walked off before a try is dead-ball: the try's 0.92 on both
        # sides (the model scored ESPN's placeholder start, EP ~5.4, EPA -0.7 on
        # average over 2004-13's ~850 such rows).
        # In overtime a try ESPN typed "Penalty" gets the same pin (_penalty_typed_try).
        EP_start=pl.when(_penalty_before_try() | _penalty_typed_try()).then(0.92).otherwise(pl.col("EP_start")),
        EP_end=pl.when(_penalty_before_try() | _penalty_typed_try())
        .then(0.92)
        .when(
            pl.col("type.text").is_in(_TRY_TYPES)
            & ~pl.col("type.text").is_in(["Defensive 2pt Conversion", "Two Point Pass", "Two Point Rush"])
            & (
                (
                    # a touchdown by its text, or by ESPN's type where the text
                    # never says so ("Dee Wiggins 7 Yd pass from Ryan Montgomery
                    # (Two-Point Run Conversion Failed)", 401525903)
                    ((_prev_play("td_play") == True) | _prev_play("type.text").str.contains("(?i)touchdown"))
                    & _prev_play("EP_end").abs().is_in([6.0, 7.0, 8.0])
                )
                | (pl.col("text").str.strip_chars().str.len_chars() == 0).fill_null(True)
            ),
        )
        .then(pl.col("EP_start"))
        .otherwise(pl.col("EP_end")),
    )


def _bridge_plays(play_df: pl.DataFrame, ot_rows: pl.Expr) -> pl.DataFrame:
    """Calculate the possession gap across clock stoppages before scoring timeout rows."""
    return (
        play_df.with_columns(
            # B12: the lag must not read a Timeout row's EP_end. That value is the
            # model scored on whatever state ESPN left on the Timeout row, and the
            # 2025 vendor template leaves a STALE one -- "Timeout TCU" at 4th & 9
            # on the 31 carried 2nd & 5 on the 35 from two plays earlier. The
            # Timeout's own EP_end is overridden to its EP_start further down, but
            # this lag was taken first, so the play after the Timeout saw a phantom
            # +2.3 discontinuity and, being a penalty play, folded it into EPA:
            # 401856766 p76, a safety published at -3.09 against -0.78 real.
            #
            # Across published 2025, penalty plays following a Timeout carried
            # |EP_between| mean 1.88 and p90 4.66 against 0.18 / 0.24 elsewhere,
            # with 25 above |EPA| 3. 2022-24 show 0.16 / 0.24, which is why it went
            # unnoticed until the new template. Forward-filling the last real play's
            # EP_end across any run of Timeouts is the same correction the override
            # below applies to the Timeout row itself.
            lag_EP_end=pl.when(pl.col("type.text") == "Timeout")
            .then(None)
            .otherwise(pl.col("EP_end"))
            .forward_fill()
            .shift(1),
            # EX-3.4-b: like lag_EP_end, the possession change the next play reads is the
            # last real play's, never a Timeout row's (punt, receiver's timeout, receiver's
            # snap is still a change of possession).
            lag_change_of_pos_team=pl.when(pl.col("type.text") == "Timeout")
            .then(None)
            .otherwise(pl.col("change_of_pos_team"))
            .forward_fill()
            .shift(1),
        )
        .with_columns(
            lag_change_of_pos_team=pl.when(pl.col("lag_change_of_pos_team").is_null())
            .then(False)
            .otherwise(pl.col("lag_change_of_pos_team")),
        )
        .with_columns(
            # B8: EP_between measures the UNEXPLAINED discontinuity since the last
            # play ended, and penalty EPA folds it in on the assumption that a gap
            # means someone's end state was wrong. After a score there is no
            # unexplained gap -- the points explain it -- and lag_EP_end is a
            # realized 7.00 rather than a field-position expectation. Adding it (the
            # possession-change branch does add) hands the next play a fictitious
            # swing of about eight points.
            #
            # 23 scrimmage penalties across 2005-2025 fall immediately after a
            # score, and 13 of them (57%) published |EPA| above 4, against a base
            # rate near 5% for scrimmage penalties generally. Zeroing the term there
            # leaves EPA as EP_end - EP_start, which is what the play itself did.
            #
            # lag_scoringPlay, not lag_scoring_play: the derived flag is not built
            # until well after __process_epa, while ESPN's own is set before this stage.
            # EX-3.4-b: read across a Timeout row, as lag_EP_end and the lagged possession
            # do (score, timeout, kickoff: the kickoff's EP_between is 0, not a turnover).
            EP_between=pl.when(
                pl.when(pl.col("type.text") == "Timeout")
                .then(None)
                .otherwise(pl.col("scoringPlay"))
                .forward_fill()
                .shift(1)
                == True
            )
            .then(0.0)
            # an overtime possession starts fresh from the 25: no gap to the last one's end
            .when(ot_rows & (pl.col("lag_change_of_pos_team") == True))
            .then(0.0)
            .when(pl.col("lag_change_of_pos_team") == True)
            .then(pl.col("EP_start") + pl.col("lag_EP_end"))
            .otherwise(pl.col("EP_start") - pl.col("lag_EP_end")),
            EP_start=pl.when(
                (pl.col("type.text").is_in(["Timeout", "End Period"])).and_(
                    pl.col("lag_change_of_pos_team") == False,
                ),
            )
            .then(pl.col("lag_EP_end"))
            .otherwise(pl.col("EP_start")),
        )
    )


def _value_play(play_df: pl.DataFrame) -> pl.DataFrame:
    """Apply kickoff and timeout conventions, then credit the net change in points."""
    # N38: "was the play ``lag_EP_end`` was forward-filled from a scoring play?".
    # Mirrors the ``lag_EP_end`` construction below exactly (skip Timeout rows,
    # forward-fill, shift), so it stays true across a RUN of Timeout rows -- ESPN
    # emits the same timeout twice in 400953391, and a plain ``lag_scoringPlay``
    # is False on the second one while its ``lag_EP_end`` is still the score's.
    lag_of_scoring_play = (
        pl.when(pl.col("type.text") == "Timeout").then(None).otherwise(pl.col("scoringPlay")).forward_fill().shift(1)
        == True
    )

    return (
        play_df.with_columns(
            EP_start=pl.when(pl.col("type.text").is_in(kickoff_vec))
            .then(pl.col("EP_start_touchback"))
            # N38: the Timeout / End Period inheritance above reads ``lag_EP_end``,
            # which after a scoring play is a REALIZED point value (8.0 for a TD
            # plus a successful two-point conversion, 7.00 for a TD plus a PAT),
            # not a field-position expectation.  The timeout row ESPN emits between
            # the score and the kickoff therefore published ``EP_start = EP_end =
            # 8.0``, outside the documented [-7, 7] band.  0.92 is the post-score
            # state this codebase already uses for exactly this row --
            # ``__process_wpa``'s ``start.ExpScoreDiff`` branch for a Timeout with
            # ``lag_scoringPlay``, and the ensuing kickoff's own
            # ``EP_start_touchback``.  Applied after ``EP_between`` is derived so
            # only the admin row's own EP moves; ``EPA`` stays 0 on it.
            .when((pl.col("type.text").is_in(["Timeout", "End Period"])).and_(lag_of_scoring_play))
            .then(0.92)
            .otherwise(pl.col("EP_start")),
        )
        .with_columns(
            EP_end=pl.when(pl.col("type.text").is_in(["Timeout"])).then(pl.col("EP_start")).otherwise(pl.col("EP_end")),
        )
        .with_columns(
            EPA=pl.when(pl.col("type.text").is_in(["Timeout"]))
            .then(0)
            # A try row realizes its own result, EP_end - EP_start, whatever the clock
            # or the penalty text on it: its start is pinned at 0.92 and its end is the
            # try's points, so neither the end-of-half loss of the possession nor the
            # EP_between of a penalty applies. 2004-13 made kicks at 0:00 booked -0.92
            # through the end-of-half branch, and "X extra point BLOCKED, Navy penalty
            # 35 yard face mask" folded a spot gap in (+0.92).
            .when(pl.col("type.text").is_in(_TRY_TYPES) | _penalty_typed_try())
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .when(
                (_SCORED_OR_TWO_POINT_RUSH.not_())
                .and_(pl.col("end_of_half") == True)
                .and_(~pl.col("type.text").is_in([*offense_score_vec, *defense_score_vec]))
            )
            .then(-1 * pl.col("EP_start"))
            .when((pl.col("type.text").is_in(kickoff_vec)).and_(pl.col("penalty_in_text") == True))
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .when(
                (pl.col("penalty_in_text") == True)
                .and_(pl.col("type.text").is_in(["Penalty"]) == False)
                .and_(pl.col("type.text").is_in(kickoff_vec) == False),
            )
            .then(pl.col("EP_end") - pl.col("EP_start") + pl.col("EP_between"))
            .otherwise(pl.col("EP_end") - pl.col("EP_start")),
        )
    )


def _scrimmage_splits(play_df: pl.DataFrame) -> pl.DataFrame:
    """Define play-type and explosive-play measures before conditional success rates."""
    return play_df.with_columns(
        def_EPA=pl.col("EPA") * -1,
        # --- EPA Summary flags ----
        EPA_scrimmage=pl.when(pl.col("scrimmage_play") == True).then(pl.col("EPA")).otherwise(None),
        EPA_rush=pl.when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == True))
        .then(pl.col("EPA"))
        .when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == False))
        .then(pl.col("EPA"))
        .otherwise(None),
        EPA_pass=pl.when(pl.col("pass") == True).then(pl.col("EPA")).otherwise(None),
        EPA_explosive=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4))
        .then(True)
        .when(((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8)))
        .then(True)
        .otherwise(False),
    )


def _success_splits(play_df: pl.DataFrame) -> pl.DataFrame:
    """Keep out-of-group results null so they do not enter the group's denominator."""
    return play_df.with_columns(
        EPA_non_explosive=pl.when(pl.col("EPA_explosive") == False).then(pl.col("EPA")).otherwise(None),
        EPA_explosive_pass=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4)).then(True).otherwise(False),
        EPA_explosive_rush=pl.when((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8)).then(True).otherwise(False),
        first_down_created=_first_down_created(),
        EPA_success=pl.when(pl.col("EPA") > 0).then(True).otherwise(False),
        EPA_success_early_down=pl.when((pl.col("EPA") > 0).and_(pl.col("early_down") == True))
        .then(True)
        .otherwise(False),
        EPA_success_early_down_pass=pl.when(
            (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
        )
        .then(True)
        .otherwise(False),
        EPA_success_early_down_rush=pl.when(
            (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
        )
        .then(True)
        .otherwise(False),
        EPA_success_late_down=pl.when((pl.col("EPA") > 0).and_(pl.col("late_down") == True))
        .then(True)
        .otherwise(False),
        EPA_success_late_down_pass=pl.when(
            (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
        )
        .then(True)
        .otherwise(False),
        EPA_success_late_down_rush=pl.when(
            (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
        )
        .then(True)
        .otherwise(False),
        EPA_success_standard_down=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
        .then(True)
        .otherwise(False),
        EPA_success_passing_down=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
        .then(True)
        .otherwise(False),
        EPA_success_pass=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True)).then(True).otherwise(False),
        EPA_success_rush=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True)).then(True).otherwise(False),
        EPA_success_EPA=pl.when(pl.col("EPA") > 0).then(pl.col("EPA")).otherwise(None),
        EPA_success_standard_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
        .then(pl.col("EPA"))
        .otherwise(None),
        EPA_success_passing_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
        .then(pl.col("EPA"))
        .otherwise(None),
        EPA_success_pass_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True))
        .then(pl.col("EPA"))
        .otherwise(None),
        EPA_success_rush_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True))
        .then(pl.col("EPA"))
        .otherwise(None),
        EPA_middle_8_success=pl.when((pl.col("EPA") > 0).and_(pl.col("middle_8") == True)).then(True).otherwise(False),
        EPA_middle_8_success_pass=pl.when(
            (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
        )
        .then(True)
        .otherwise(False),
        EPA_middle_8_success_rush=pl.when(
            (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
        )
        .then(True)
        .otherwise(False),
    )


def _penalty_and_special_teams(play_df: pl.DataFrame) -> pl.DataFrame:
    """Separate the observed play delta from the penalty's isolated effect."""
    return play_df.with_columns(
        # B9: EPA_penalty is meant to isolate the PENALTY's effect, so a flag
        # that had no effect must read zero. A declined penalty leaves the play
        # exactly as it was and an offsetting pair replays the down, yet both
        # were taking the branches below and inheriting the PLAY's EP swing:
        # "Old Dominion Penalty, Defensive Holding (Bryce Duke) declined"
        # published +3.50. Roughly 97% of declined and offsetting rows carried a
        # nonzero value -- 286 of 296 in 2022, 158 of 161 in 2024, 314 of 319 in
        # 2025 -- with a dozen per season above |2|.
        #
        # This is as far as the direct calculation goes for now. The remaining
        # case, an ACCEPTED penalty on a play that stands, needs the counter-
        # factual end spot, which is the actual end spot less the penalty's
        # SIGNED yardage -- and that sign is not available. penalty_yards_signed
        # carries a reliable magnitude (|start - end| matches it on 96.8-97.2% of
        # no-play rows) but not a reliable sign: the text's own sign agreed with
        # the observed direction on only 45% of them, and the sign it now takes
        # from penalized_team gets to 88.8-90.4%. An 11% sign error mirrors the
        # yardage, which is the defect class parts (c) through (e) exist to
        # repair, so it is not built on that.
        #
        # No-play penalties need no counterfactual: the play never happened, so
        # the state that would have stood IS the start state, and EP_end -
        # EP_start already measures exactly the flag.
        EPA_penalty=pl.when(
            (pl.col("penalty_declined") == True).or_(pl.col("penalty_offset") == True),
        )
        .then(0.0)
        .when(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]))
        .then(pl.col("EPA"))
        .when(pl.col("penalty_in_text") == True)
        .then(pl.col("EP_end") - pl.col("EP_start"))
        .otherwise(None),
        # B11: the penalty's OWN effect, isolated from the play it rode on.
        # Declined / offsetting: zero. No-play and standalone rows: the flag
        # is the whole change, so EP_end - EP_start already is it. Scrimmage
        # plays that stand: actual end against the counterfactual end. Kicks,
        # returns, turnovers, scoring plays: null -- not yet safe to state.
        EPA_penalty_direct=pl.when(
            (pl.col("penalty_declined") == True).or_(pl.col("penalty_offset") == True),
        )
        .then(0.0)
        .when(pl.col("EP_penalty_cf").is_not_null())
        .then(pl.col("EP_end") - pl.col("EP_penalty_cf"))
        .when(
            (pl.col("penalty_flag") == True).and_(
                (pl.col("penalty_no_play") == True).or_(
                    pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]),
                ),
            ),
        )
        .then(pl.col("EP_end") - pl.col("EP_start"))
        .otherwise(None),
        EPA_sp=pl.when(
            (pl.col("fg_attempt") == True).or_(pl.col("punt") == True).or_(pl.col("kickoff_play") == True),
        )
        .then(pl.col("EPA"))
        .otherwise(False),
        EPA_fg=pl.when(pl.col("fg_attempt") == True).then(pl.col("EPA")).otherwise(None),
        EPA_punt=pl.when(pl.col("punt") == True).then(pl.col("EPA")).otherwise(None),
        EPA_kickoff=pl.when(pl.col("kickoff_play") == True).then(pl.col("EPA")).otherwise(None),
    )


def adjust_epa(play_df: pl.DataFrame, ot_rows: pl.Expr) -> pl.DataFrame:
    """Turn row-aligned state predictions into per-play points and their splits."""
    return (
        play_df.pipe(_realize_scores, ot_rows)
        .pipe(_settle_tries_and_half_ends)
        .pipe(_bridge_plays, ot_rows)
        .pipe(_value_play)
        .pipe(_scrimmage_splits)
        .pipe(_success_splits)
        .pipe(_penalty_and_special_teams)
    )
