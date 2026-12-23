"""CFB play labels between penalty setup and ESPN's scoring-row correction.

Every with_columns stage reads the prior type.text. A later correction may
override an earlier one, including on a turnover recovered for a score.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb.model_vars import defense_score_vec, int_vec
from sportsdataverse.football import espn_text as _espn_text


def classify_plays(play_df: pl.DataFrame, *, ruling: pl.Expr) -> pl.DataFrame:
    """Apply label corrections in pipeline order, without changing the raw play text."""
    # Who scored a touchdown the text names: ESPN scored the row and the start team's
    # margin (__add_team_score_variables) rose or fell by six or more.
    _margin_change = pl.col("end.pos_score_diff") - pl.col("start.pos_score_diff")
    _scored_td = (pl.col("td_play") == True) & (pl.col("scoringPlay") == True)  # noqa: E712
    offence_scored_td = _scored_td & (_margin_change >= 6)
    defence_scored_td = _scored_td & (_margin_change <= -6)

    play_df = _legacy_labels(play_df)
    play_df = _turnovers(play_df)
    play_df = _touchdowns(play_df, offence_scored_td)
    play_df = _blocked_kicks(play_df)
    play_df = _passing_outcomes(play_df, ruling)
    play_df = _turnover_scorer(play_df, offence_scored_td, defence_scored_td)
    play_df = _return_scores(play_df)
    play_df = _safeties_and_tries(play_df)
    return _extra_point_downs(play_df)


def _legacy_labels(play_df: pl.DataFrame) -> pl.DataFrame:
    # --- Legacy / pre-2014 ESPN label normalization ----
    # These raw labels appear only in older seasons (verified 2004-2013); every
    # rule is gated on the raw label, so it is a no-op on modern data.
    return play_df.with_columns(
        # ESPN's pre-2014 *successful* two-point label is the bare "2pt Conversion"
        # (failed ones are already "Two-Point Conversion Missed"). Resolve good/missed
        # via scoringPlay so the play routes through the two-point EPA/scoring path
        # instead of being treated as a generic scrimmage play.
        pl.when(
            (pl.col("type.text") == "2pt Conversion")
            .and_(pl.col("scoringPlay") == True)
            # the text wins over scoringPlay: "Two-point conversion attempt, Aaron Opelt
            # pass failed." is scored in 292542649 (the score does not move)
            .and_(pl.col("text").str.contains(r"(?i)failed|no good").fill_null(False).not_())
        )
        .then(pl.lit("Two-Point Conversion Good"))
        .when(pl.col("type.text") == "2pt Conversion")
        .then(pl.lit("Two-Point Conversion Missed"))
        # 2004 "Unknown" is a grab-bag of period/game markers and a few misclassified
        # kicks. The markers are dropped before the plays are ordered (_UNTYPED_ADMIN_RE);
        # relabel the real kicks from the text so they get a proper type + EPA instead of
        # being scored as generic plays.
        .when(
            (pl.col("type.text") == "Unknown")
            .and_(pl.col("text").str.contains(r"(?i)field goal"))
            .and_(pl.col("text").str.contains(r"(?i)no good|missed|blocked")),
        )
        .then(pl.lit("Field Goal Missed"))
        .when(
            (pl.col("type.text") == "Unknown")
            .and_(pl.col("text").str.contains(r"(?i)field goal"))
            .and_(pl.col("text").str.contains(r"(?i)is good")),
        )
        .then(pl.lit("Field Goal Good"))
        .when(
            (pl.col("type.text") == "Unknown")
            .and_(pl.col("text").str.contains(r"(?i)extra point"))
            .and_(pl.col("text").str.contains(r"(?i)no good|missed|blocked")),
        )
        .then(pl.lit("Extra Point Missed"))
        .when(
            (pl.col("type.text") == "Unknown")
            .and_(pl.col("text").str.contains(r"(?i)extra point"))
            .and_(pl.col("text").str.contains(r"(?i)is good")),
        )
        .then(pl.lit("Extra Point Good"))
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    )


def _turnovers(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # 2025+ ESPN files a pick whose returner fumbles out of bounds as "Fumble";
            # it is an interception, not a strip sack for the rule below to retype.
            pl.when((pl.col("type.text") == "Fumble").and_(pl.col("text").str.contains("(?i)pass intercepted")))
            .then(pl.lit("Interception Return"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # --- Fix Strip Sacks to Fumbles ----
            pl.when(
                (pl.col("fumble_vec") == True)
                .and_(pl.col("pass") == True)
                .and_(pl.col("change_of_poss") == 1)
                .and_(pl.col("td_play") == False)
                .and_(pl.col("start.down") != 4)
                .and_(pl.col("type.text").is_in(defense_score_vec) == False)
                # Do not sweep interception-return-fumbles into "Fumble Recovery
                # (Opponent)": the interception already set change_of_poss=1, so the
                # strip-sack predicate matches a pick whose returner later fumbles.
                # ESPN's original int label is still present here (normalization to
                # "Interception Return" happens later in this method), so guard on it.
                .and_(pl.col("type.text").is_in(int_vec) == False),
            )
            .then(pl.lit("Fumble Recovery (Opponent)"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("fumble_vec") == True)
                .and_(pl.col("pass") == True)
                .and_(pl.col("change_of_poss") == 1)
                .and_(pl.col("td_play") == True)
                # Same interception guard as the non-TD strip-sack rule above: a
                # pick-six is an "Interception Return Touchdown", not a fumble TD.
                .and_(pl.col("type.text").is_in(int_vec) == False),
            )
            .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # --- Fix rushes with fumbles and a change of possession to fumbles----
            pl.when(
                (pl.col("fumble_vec") == True)
                .and_(pl.col("rush") == True)
                .and_(pl.col("change_of_poss") == 1)
                .and_(pl.col("td_play") == False)
                .and_(pl.col("start.down") != 4)
                .and_(pl.col("type.text").is_in(defense_score_vec) == False),
            )
            .then(pl.lit("Fumble Recovery (Opponent)"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("fumble_vec") == True)
                .and_(pl.col("rush") == True)
                .and_(pl.col("change_of_poss") == 1)
                .and_(pl.col("td_play") == True),
            )
            .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )


def _touchdowns(play_df: pl.DataFrame, offence_scored_td: pl.Expr) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # -- Fix kickoff fumble return TDs ----
            pl.when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("change_of_poss") == 1)
                .and_(pl.col("td_play") == True)
                .and_(pl.col("td_check") == True),
            )
            .then(pl.lit("Kickoff Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix punt return TDs ----
            pl.when((pl.col("punt_play") == True).and_(pl.col("td_play") == True).and_(pl.col("td_check") == True))
            .then(pl.lit("Punt Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix kick return TDs ----
            pl.when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("td_play") == True)
                .and_(pl.col("td_check") == True),
            )
            .then(pl.lit("Kickoff Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix rush/pass tds that aren't explicit----
            # td_check needs the word "touchdown"; "Kirk Rice run for 5 yds for a TD, (Ben
            # Hicks KICK)" (2014-26, typed "Rush") names it only as "TD" and counts when
            # ESPN scored it for the rushing team.
            pl.when(
                (pl.col("td_play") == True)
                .and_(pl.col("rush") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_((pl.col("td_check") == True) | offence_scored_td)
                # a run ESPN typed "Penalty" had its touchdown taken back ("... to the BGSU00 TOUCHDOWN ...
                # PENALTY ISU Holding", 401856798; "... TOUCHDOWN nullified by penalty")
                .and_(pl.col("type.text") != "Penalty"),
            )
            .then(pl.lit("Rushing Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("td_play") == True)
                .and_(pl.col("pass") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("td_check") == True)
                .and_(pl.col("type.text").is_in(int_vec) == False),
            )
            .then(pl.lit("Passing Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Pass"]))
                .and_(pl.col("statYardage") == pl.col("start.yardsToEndzone"))
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("type.text").is_in(int_vec) == False),
            )
            .then(pl.lit("Passing Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )


def _blocked_kicks(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            pl.when(
                (pl.col("type.text").is_in(["Blocked Field Goal"])).and_(
                    pl.col("text").str.contains("(?i)for a TD"),
                ),
            )
            .then(pl.lit("Blocked Field Goal Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when((pl.col("type.text").is_in(["Blocked Punt"])).and_(pl.col("text").str.contains("(?i)for a TD")))
            .then(pl.lit("Blocked Punt Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix blocked field goals typed "Extra Point Missed" ----
            # A row typed "Extra Point Missed" whose text shows a blocked FIELD GOAL --
            # "blocked" plus an FG/field-goal token -- is that blocked field goal (the TD
            # variant when returned for a score); a genuine blocked/missed PAT (no FG token)
            # is left untouched. sdv-py itself no longer produces such rows: four string
            # relabels in __helper_cfb_pbp_features turned ESPN's own "Blocked Field Goal
            # (Touchdown)" into "Extra Point Missed" until #641, and this rule only restored
            # the ones whose text names the field goal and the block.
            pl.when(
                (pl.col("type.text") == "Extra Point Missed")
                .and_(pl.col("text").str.contains("(?i)blocked"))
                .and_(pl.col("text").str.contains(r"(?i)\bfg\b|field goal"))
                .and_((pl.col("td_play") == True).or_(pl.col("text").str.contains("(?i)for a TD"))),
            )
            .then(pl.lit("Blocked Field Goal Touchdown"))
            .when(
                (pl.col("type.text") == "Extra Point Missed")
                .and_(pl.col("text").str.contains("(?i)blocked"))
                .and_(pl.col("text").str.contains(r"(?i)\bfg\b|field goal")),
            )
            .then(pl.lit("Blocked Field Goal"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix duplicated TD play_type labels----
            pl.col("type.text").str.replace(r"(?i)Touchdown Touchdown", "Touchdown").alias("type.text"),
        )
    )


def _passing_outcomes(play_df: pl.DataFrame, ruling: pl.Expr) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # -- Fix Pass Interception Return TD play_type labels----
            pl.when(pl.col("text").str.contains("(?i)pass intercepted for a TD"))
            .then(pl.lit("Interception Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix Sack/Fumbles Touchdown play_type labels----
            pl.when(
                (pl.col("text").str.contains("(?i)sacked"))
                .and_(pl.col("text").str.contains("(?i)fumbled"))
                .and_(pl.col("text").str.contains("(?i)TD")),
            )
            .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # -- Fix generic pass plays ----
            ##-- first one looks for complete pass
            pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass complete")))
            .then(pl.lit("Pass Completion"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            ##-- second one looks for incomplete pass
            pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass incomplete")))
            .then(pl.lit("Pass Incompletion"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            ##-- third one looks for interceptions
            pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass intercepted")))
            .then(pl.lit("Pass Interception"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            ##-- fourth one looks for sacked
            pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)sacked")))
            .then(pl.lit("Sack"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            ##-- fifth one play type is Passing Touchdown, but its intercepted
            pl.when(
                (pl.col("type.text") == "Passing Touchdown").and_(
                    pl.col("text").str.contains("(?i)pass intercepted for a TD"),
                ),
            )
            .then(pl.lit("Interception Return Touchdown"))
            # A pick typed "Passing Touchdown" with no completion in the text: three 2005 pick-sixes
            # ("Richard Kovalcheck pass intercepted by Eric Weddle at the AAL 24, returned for 24 yards
            # for a TOUCHDOWN.", 252450254161), six 2005 picks that scored nothing ("Reggie McNeal pass
            # intercepted by Sergio Gilliam at the CCL 19, returned for 38 yards to the TTJ 43.",
            # 252460228083; ESPN's scoringPlay is False on those six) and one 2012 pick-six ("Dysert, Zac
            # pass pass intended for Cruse, Andy intercepted by Gates, BooBoo ... TOUCHDOWN",
            # 322870189223). Their score does not move on the row, so the margin rule below misses them,
            # and the type booked a completion and the thrower's touchdown; nflfastR books a pick an
            # attempt and an interception, never a completion. A touchdown pass whose try was picked
            # ("... for a TD, (Kyle Bolin intercepted )") names no interceptor and stays.
            .when(
                (pl.col("type.text") == "Passing Touchdown")
                & ruling.str.contains(r"(?i)\bintercepted by\b")
                & ~ruling.str.contains(r"(?i)\bpass complete|(?:pass from|touchdown|\btd\b).*\bintercepted by")
            )
            .then(
                pl.when(_espn_text.returned_for_touchdown("text"))
                .then(pl.lit("Interception Return Touchdown"))
                .otherwise(pl.lit("Interception Return"))
            )
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # --- Moving non-Touchdown pass interceptions to one play_type: "Interception Return" -----
            pl.when(pl.col("type.text").is_in(["Interception", "Pass Interception", "Pass Interception Return"]))
            .then(pl.lit("Interception Return"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )


def _turnover_scorer(play_df: pl.DataFrame, offence_scored_td: pl.Expr, defence_scored_td: pl.Expr) -> pl.DataFrame:
    # ESPN's scorer (end.team, as scoringPlays[] credits it) is the snap team; a frame without
    # the team ids (a unit test's slice) has no scorer to read
    _scorer_is_snap_team = (
        pl.col("end.team.id").cast(pl.Int64) == pl.col("start.team.id").cast(pl.Int64)
        if {"end.team.id", "start.team.id"} <= set(play_df.columns)
        else pl.lit(False)
    )
    return play_df.with_columns(
        # -- A return touchdown in a text shape the rules above do not know. An
        # interception: "... pass intercepted by R. Ruud at the Nebr 35, returned for 35
        # yards for a TD." (2004-13, typed "Pass Interception" or, 2004-07, "Passing
        # Touchdown") and "... pass intercepted by #14 R.Pleasant at ARK49 #14 R.Pleasant
        # return 49 yards to the ARK00 TOUCHDOWN" (2025+); a fumble: "... fumbled by #7
        # at UL30 forced by #1 recovered by LT #9 at UL30 #9 return 30 yards to the UL00
        # TOUCHDOWN" (2025+, typed "Fumble Recovery (Opponent)"). The row realized the
        # thrower's EP after a turnover (EPA about +0.5) or an offensive touchdown (+7)
        # instead of the defense's touchdown. The text says the turnover was returned
        # for the score and the thrower's margin fell by 6 or more; where ESPN's start
        # team is the returner, the row is left as it is.
        pl.when(
            defence_scored_td
            & _espn_text.returned_for_touchdown("text")
            & pl.col("type.text").is_in(["Interception Return", "Passing Touchdown"])
            & pl.col("text").str.contains("(?i)intercept"),
        )
        .then(pl.lit("Interception Return Touchdown"))
        .when(
            defence_scored_td
            & _espn_text.returned_for_touchdown("text")
            & (pl.col("type.text") == "Fumble Recovery (Opponent)"),
        )
        .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
        # A field goal the defense returned for the score, typed as the kick: "Nico
        # Grasu 42 yard field goal BLOCKED, Zack Follett for 65 yards return for a
        # TOUCHDOWN." / "Ross Thevenot 46 yard field goal GOOD, Quentin Cotton for 44
        # yards, to the Tulan 0 for a TOUCHDOWN." (2007-13, and two 2025-26 rows;
        # ESPN's score gives the kicker nothing). As "Field Goal Good" the row
        # realized the kicker's made field goal (EP_end 3). The blocked and missed
        # field-goal return touchdowns are the defense's scoring types.
        .when(
            defence_scored_td
            & pl.col("type.text").is_in(["Field Goal Good", "Field Goal Missed"])
            & pl.col("text").str.contains(r"(?i)field goal|\bfg\b"),
        )
        .then(
            pl.when(pl.col("text").str.contains(r"(?i)block"))
            .then(pl.lit("Blocked Field Goal Touchdown"))
            .otherwise(pl.lit("Missed Field Goal Return Touchdown"))
        )
        # A kickoff the kicking team recovered and took in for the score: "Ben
        # Vroman kickoff for 69 yards returned by Curtis Marsh, fumbled, recovered by
        # Utah Elijah Wesson at the UthSt 20, Elijah Wesson for 20 yards, to the UthSt
        # 0 for a TOUCHDOWN." The kickoff fumble rule above typed it the receiver's
        # "Kickoff Return Touchdown", so the receiver realized the kicking team's 6.
        .when(
            defence_scored_td & (pl.col("type.text") == "Kickoff Return Touchdown") & (pl.col("fumble_vec") == True)  # noqa: E712
        )
        .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
        # The offense's own fumble recovered for the score: "Keenan Reynolds rush for no
        # gain, fumbled, recovered by Navy Jake Zuzek in the end zone for a TOUCHDOWN"
        # (typed "Rush"; also "Pass Completion", "Fumble Recovery (Own)"). The rush and
        # pass touchdown rules leave out every fumble, so the row kept its
        # scrimmage type and realized the model's end state instead of the touchdown.
        .when(
            offence_scored_td
            & (pl.col("fumble_vec") == True)  # noqa: E712
            & pl.col("type.text").is_in(
                ["Rush", "Pass Completion", "Pass Reception", "Pass", "Sack", "Fumble Recovery (Own)"]
            )
        )
        .then(pl.lit("Fumble Recovery (Own) Touchdown"))
        # An interception the offense got back and took in: "Stephen Calvert pass
        # intercepted for a TD Lee Moses return for 15 yds for a TD Lee Moses fumbled,
        # recovered by Liber Khaleb Coleman, return for 21 yds" (401013365). ESPN types it
        # an interception return, so the passer's own team's seven landed as the
        # defense's; ESPN's scorer (end.team, as scoringPlays[] credits it) is the snap
        # team. The interception stays on the passer (int reads it from the text).
        .when(
            (pl.col("scoringPlay") == True)  # noqa: E712
            & pl.col("type.text").is_in(
                [
                    "Pass Interception Return",
                    "Pass Interception Return Touchdown",
                    "Interception Return",
                    "Interception Return Touchdown",
                ]
            )
            & _scorer_is_snap_team
            & pl.col("text").str.contains(r"(?i)intercept.*fumbl")
        )
        .then(pl.lit("Fumble Recovery (Own) Touchdown"))
        # the offense's own fumble ESPN filed as the defense's return (_own_fumble_touchdown_misfiled)
        .when(pl.col("_own_fumble_td") == True if "_own_fumble_td" in play_df.columns else pl.lit(False))
        .then(pl.lit("Fumble Recovery (Own) Touchdown"))
        .otherwise(pl.col("type.text"))
        .alias("type.text"),
    )


def _return_scores(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # --- Moving Kickoff/Punt Touchdowns without fumbles to Kickoff/Punt Return Touchdown
            pl.when((pl.col("type.text") == "Kickoff Touchdown").and_(pl.col("fumble_vec") == False))
            .then(pl.lit("Kickoff Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text") == "Kickoff").and_(pl.col("td_play") == True).and_(pl.col("fumble_vec") == False),
            )
            .then(pl.lit("Kickoff Return Touchdown"))
            .when(
                (pl.col("type.text") == "Kickoff")
                .and_(pl.col("text").str.contains("(?i)for a TD"))
                .and_(pl.col("fumble_vec") == False),
            )
            .then(pl.lit("Kickoff Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text").is_in(["Kickoff", "Kickoff Return (Offense)"]))
                .and_(pl.col("fumble_vec") == True)
                .and_(pl.col("change_of_poss") == 1),
            )
            .then(pl.lit("Kickoff Team Fumble Recovery"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text") == "Punt Touchdown")
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("change_of_poss") == 1),
            )
            .then(pl.lit("Punt Return Touchdown"))
            .when(
                (pl.col("type.text") == "Punt")
                .and_(pl.col("text").str.contains("(?i)for a TD"))
                .and_(pl.col("change_of_poss") == 1),
            )
            .then(pl.lit("Punt Return Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text") == "Punt").and_(pl.col("fumble_vec") == True).and_(pl.col("change_of_poss") == 0),
            )
            .then(pl.lit("Punt Team Fumble Recovery"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(pl.col("type.text").is_in(["Punt Touchdown"]))
            .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
            .when(
                (pl.col("scoringPlay") == True).and_(pl.col("punt_play") == True).and_(pl.col("change_of_poss") == 0),
            )
            .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(pl.col("type.text").is_in(["Kickoff Touchdown"]))
            .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text").is_in(["Fumble Return Touchdown"])).and_(
                    (pl.col("pass") == True).or_(pl.col("rush") == True),
                ),
            )
            .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )


def _safeties_and_tries(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            # --- Safeties (kickoff, punt, penalty) ----
            pl.when(
                (pl.col("type.text").is_in(["Pass Reception", "Rush", "Rushing Touchdown"]))
                .and_((pl.col("pass") == True).or_(pl.col("rush") == True))
                .and_(pl.col("safety") == True),
            )
            .then(pl.lit("Safety"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(pl.col("kickoff_safety") == True)
            .then(pl.lit("Kickoff (Safety)"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(pl.col("punt_safety") == True)
            .then(pl.lit("Punt (Safety)"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(pl.col("penalty_safety") == True)
            .then(pl.lit("Penalty (Safety)"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when((pl.col("type.text") == "Extra Point Good").and_(pl.col("text").str.contains("(?i)Two-Point")))
            .then(pl.lit("Two-Point Conversion Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                (pl.col("type.text") == "Extra Point Missed").and_(pl.col("text").str.contains("(?i)Two-Point")),
            )
            .then(pl.lit("Two-Point Conversion Missed"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )


def _extra_point_downs(play_df: pl.DataFrame) -> pl.DataFrame:
    # --- Normalize separate extra-point rows to the no-down sentinel ----
    # Pre-2005 games sometimes carry a real down/distance on the separate
    # extra-point rows (2005+ already use -1, and two-point rows already use -1
    # in every era). Force the sentinel so these no-down scoring plays stay out
    # of down-based logic consistently. Extra-point rows are scrimmage_play=False,
    # so this never touches scrimmage aggregates; and modern games have no
    # separate extra-point rows, so this is a strictly pre-2005 normalization.
    _pat_set = ["Extra Point Good", "Extra Point Missed"]
    return play_df.with_columns(
        pl.when(pl.col("type.text").is_in(_pat_set).and_(pl.col("start.down") >= 0))
        .then(pl.lit(-1))
        .otherwise(pl.col("start.down"))
        .alias("start.down"),
        pl.when(pl.col("type.text").is_in(_pat_set).and_(pl.col("start.distance") >= 0))
        .then(pl.lit(-1))
        .otherwise(pl.col("start.distance"))
        .alias("start.distance"),
    )
