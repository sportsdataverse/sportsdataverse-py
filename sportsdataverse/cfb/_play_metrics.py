"""College play metrics after series and yardage repair, before EPA.

Each with_columns block reads only the preceding frame. Keep column order
stable for consumers and make a separate pass only to read a new column.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb._yardage import ball_yards, penalty_typed_carry_or_pass
from sportsdataverse.cfb.model_vars import penalty


def _penalty_restart() -> dict[str, pl.Expr]:
    """Map penalty flags and the original spot to new_down and new_distance.

    Only a penalty first down resets the distance. A declined penalty can
    advance the down when the offset status is known. If either flag is
    missing, keep the recorded spot rather than inferring a declined foul.
    """
    is_penalty = pl.col("type.text").is_in(penalty)
    first_down = is_penalty & (pl.col("penalty_1st_conv") == True)
    declined = (
        is_penalty
        & (pl.col("penalty_1st_conv") == False)
        & pl.col("penalty_offset").is_not_null()
        & (pl.col("penalty_declined") == True)
    )
    down = pl.col("start.down")
    distance = pl.col("start.distance")
    gain = pl.col("statYardage")
    return {
        "new_down": pl.when(first_down)
        .then(1)
        .when(declined & (gain < distance) & (down <= 3))
        .then(down + 1)
        .when(declined & (gain < distance) & (down == 4))
        .then(1)
        .when(declined & (gain >= distance))
        .then(1)
        .otherwise(down),
        "new_distance": pl.when(first_down).then(10).otherwise(distance),
    }


def _situation_and_carries(plays: pl.DataFrame) -> pl.DataFrame:
    """Read original spot, clocks and carry labels to flag situations and cap rushing gains."""
    return plays.with_columns(
        **_penalty_restart(),
        middle_8=pl.when(
            (pl.col("start.adj_TimeSecsRem") >= 1560).and_(pl.col("start.adj_TimeSecsRem") <= 2040),
        )
        .then(True)
        .otherwise(False),
        # Field-position flags measure distance to the OPPONENT's goal line, not ESPN's
        # absolute yardLine. yardLine runs 0-100 across the field, so `<= 20` picked out
        # plays backed up against one particular end zone -- the red zone for the team going
        # one way and its own shadow for the team going the other. On 401864570 that left
        # goal_to_go false on all 8 plays ESPN itself labels "& Goal", and rz_play true on
        # 14 of the 24 real red-zone snaps.
        rz_play=pl.when(pl.col("start.yardsToEndzone") <= 20).then(True).otherwise(False),
        under_2=pl.when(pl.col("start.TimeSecsRem") <= 120).then(True).otherwise(False),
        # goal-to-go is an equality, not a threshold: the line to gain IS the goal line, so
        # the distance needed equals the yards remaining. `>=` would also swallow a feed row
        # where distance exceeds yards-to-goal, which is not a real down and distance.
        goal_to_go=pl.when(pl.col("start.distance") == pl.col("start.yardsToEndzone")).then(True).otherwise(False),
        scoring_opp=pl.when(pl.col("start.yardsToEndzone") <= 40).then(True).otherwise(False),
        # Gate on `rush`, the stuff-rate denominator, not `type.text == "Rush"`: a carry the
        # feed types as a fumble recovery or a safety is a rush in the denominator, so with the
        # literal type it could never count as a stuff (401856886: three carries lost 2-6
        # yards that way). cfbfastR's stuffed_run gates on `rush == 1` too. Kneels stay out.
        stuffed_run=pl.when(
            (pl.col("rush") == True)
            .and_(pl.col("yds_rushed") <= 0)
            .and_(pl.col("kneel_down").fill_null(False) == False)
        )
        .then(True)
        .otherwise(False),
        stopped_run=pl.when(
            (pl.col("rush") == True)
            .and_(pl.col("yds_rushed") <= 2)
            .and_(pl.col("kneel_down").fill_null(False) == False)
        )
        .then(True)
        .otherwise(False),
        # An "opportunity" is a carry where the blocking did its job, i.e. the run
        # REACHED 4 yards -- cfbfastR's espn_cfb_15 oracle is
        # `opportunity_run = ((rush == 1) & (yds_rushed >= 4))`, and the sibling
        # cfb-data producer agrees. This was inverted to `<= 4`, which also made
        # opp_highlight_yards identically 0 (its gate demanded <= 4 rushing yards
        # while highlight yards only accrue from 4 up, so the two could never
        # co-occur).
        # Gate on `rush`, not `type.text == "Rush"`. The literal play-type
        # string excludes "Rushing Touchdown" and "Fumble Recovery (Own)"
        # rushes, so a 4-yard rushing TD was not counted as an opportunity;
        # cfbfastR's oracle gates on `rush == 1`. It also left
        # adj_rush_yardage null on those plays while line_yards below gates
        # on `rush`, so the decomposition disagreed with itself.
        opportunity_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4)).then(True).otherwise(False),
        highlight_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 8)).then(True).otherwise(False),
        # The standard per-yard adjusted-line-yards band (losses 120%, yards 0-4 100%, yards
        # 5-10 50%, beyond 10 0%; cap 7), the NFL processor's twin: the line takes half of
        # yards 5-10, the carrier (second level) the other half, open field everything past
        # 10, so the three parts sum to the carry. It was a 0-3 / 4-8 / cap 5.5 band (C-NF-3).
        adj_rush_yardage=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
        .then(10)
        .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
        .then(pl.col("yds_rushed"))
        .otherwise(None),
    )


def _rush_credits(plays: pl.DataFrame) -> pl.DataFrame:
    """Split capped gains into line, second-level and open-field yards before adding highlight yards."""
    return plays.with_columns(
        line_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") < 0))
        .then(1.2 * pl.col("adj_rush_yardage"))
        .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 4))
        .then(pl.col("adj_rush_yardage"))
        .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
        .then(4 + 0.5 * (pl.col("adj_rush_yardage") - 4))
        .when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
        .then(7.0)
        .otherwise(None),
        second_level_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4))
        .then(0.5 * (pl.col("adj_rush_yardage") - 4))
        .when(pl.col("rush") == True)
        .then(0)
        .otherwise(None),
        open_field_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
        .then(pl.col("yds_rushed") - pl.col("adj_rush_yardage"))
        .when(pl.col("rush") == True)
        .then(0)
        .otherwise(None),
    ).with_columns(
        highlight_yards=pl.col("second_level_yards") + pl.col("open_field_yards"),
    )


def _short_yardage(plays: pl.DataFrame) -> pl.DataFrame:
    """Combine highlight yards, down, distance and scrimmage flags to identify short and power attempts."""
    return (
        plays.with_columns(
            opp_highlight_yards=pl.when(pl.col("opportunity_run") == True)
            .then(pl.col("highlight_yards"))
            .when((pl.col("opportunity_run") == False).and_(pl.col("rush") == True))
            .then(0)
            .otherwise(None),
            short_rush_success=pl.when(
                (pl.col("start.distance") < 2)
                .and_(pl.col("rush") == True)
                .and_(pl.col("statYardage") >= pl.col("start.distance")),
            )
            .then(True)
            .when(
                (pl.col("start.distance") < 2)
                .and_(pl.col("rush") == True)
                .and_(pl.col("statYardage") < pl.col("start.distance")),
            )
            .then(False)
            .otherwise(None),
            short_rush_attempt=pl.when((pl.col("start.distance") < 2).and_(pl.col("rush") == True))
            .then(True)
            .when((pl.col("start.distance") >= 2).and_(pl.col("rush") == True))
            .then(False)
            .otherwise(None),
            # Power success is a run on 3rd or 4th down with TWO YARDS OR LESS to go, plus a run
            # on 1st- or 2nd-and-goal from the two or closer. The old form tested `distance < 2`,
            # which drops every 3rd-and-2 -- the most common power down there is -- and carried no
            # goal-line clause at all. The attempt flag's two branches were also identical, so its
            # False branch was unreachable and the column was True-or-null rather than boolean.
            _power_situation=(pl.col("rush") == True).and_(
                (pl.col("start.down").is_in([3, 4]).and_(pl.col("start.distance") <= 2)).or_(
                    pl.col("start.down")
                    .is_in([1, 2])
                    .and_(pl.col("start.distance") == pl.col("start.yardsToEndzone"))
                    .and_(pl.col("start.yardsToEndzone") <= 2)
                )
            ),
            early_down=pl.when(
                ((pl.col("down_1") == True).or_(pl.col("down_2") == True)).and_(pl.col("scrimmage_play") == True),
            )
            .then(True)
            .otherwise(False),
            late_down=pl.when(
                ((pl.col("down_3") == True).or_(pl.col("down_4"))).and_(pl.col("scrimmage_play") == True),
            )
            .then(True)
            .otherwise(False),
        )
        .with_columns(
            power_rush_attempt=pl.when(pl.col("rush") == True).then(pl.col("_power_situation")).otherwise(None),
            power_rush_success=pl.when(pl.col("_power_situation"))
            .then(pl.col("statYardage") >= pl.col("start.distance"))
            .when(pl.col("rush") == True)
            .then(False)
            .otherwise(None),
        )
        .drop("_power_situation")
    )


def _down_and_disruption(plays: pl.DataFrame) -> pl.DataFrame:
    """Derive standard and passing downs and losses, then use the loss flag for havoc and play splits."""
    return plays.with_columns(
        early_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("early_down") == True))
        .then(True)
        .otherwise(False),
        early_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("early_down") == True))
        .then(True)
        .otherwise(False),
        late_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("late_down") == True)).then(True).otherwise(False),
        late_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("late_down") == True)).then(True).otherwise(False),
        # a later down whose distance the feed lost (NM-0293) is neither: null, not a silent False
        standard_down=pl.when(
            pl.col("scrimmage_play") & pl.col("start.down").is_in([2, 3, 4]) & pl.col("start.distance").is_null()
        )
        .then(None)
        .when((pl.col("scrimmage_play") == True).and_(pl.col("down_1") == True))
        .then(True)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_2") == True).and_(pl.col("start.distance") < 8),
        )
        .then(True)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_3") == True).and_(pl.col("start.distance") < 5),
        )
        .then(True)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_4") == True).and_(pl.col("start.distance") < 5),
        )
        .then(True)
        .otherwise(False),
        passing_down=pl.when(
            pl.col("scrimmage_play") & pl.col("start.down").is_in([2, 3, 4]) & pl.col("start.distance").is_null()
        )
        .then(None)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_2") == True).and_(pl.col("start.distance") >= 8),
        )
        .then(True)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_3") == True).and_(pl.col("start.distance") >= 5),
        )
        .then(True)
        .when(
            (pl.col("scrimmage_play") == True).and_(pl.col("down_4") == True).and_(pl.col("start.distance") >= 5),
        )
        .then(True)
        .otherwise(False),
        TFL=pl.when(
            ((pl.col("type.text") != "Penalty") | penalty_typed_carry_or_pass())
            .and_(pl.col("sp") == False)
            .and_(ball_yards() < 0),
        )
        .then(True)
        .when(pl.col("sack_vec") == True)
        .then(True)
        .otherwise(False),
    ).with_columns(
        TFL_pass=pl.when((pl.col("TFL") == True).and_(pl.col("pass") == True)).then(True).otherwise(False),
        TFL_rush=pl.when((pl.col("TFL") == True).and_(pl.col("rush") == True)).then(True).otherwise(False),
        havoc=pl.when(pl.col("pass_breakup") == True)
        .then(True)
        .when(pl.col("TFL") == True)
        .then(True)
        .when(pl.col("int") == True)
        .then(True)
        .when(pl.col("forced_fumble") == True)
        .then(True)
        .otherwise(False),
    )


def after_columns(plays: pl.DataFrame) -> pl.DataFrame:
    """Add post-play situational, rushing and disruption metrics in dependency order."""
    plays = _situation_and_carries(plays)
    plays = _rush_credits(plays)
    plays = _short_yardage(plays)
    return _down_and_disruption(plays)
