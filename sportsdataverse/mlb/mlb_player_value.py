"""MLB player value from our own play-by-play parts: runs above average, then wins above replacement.

Every part is a season's runs against the league average, so parts add across a player, a club and
the league. No other site's value number is an input, a target or a tuning check.

**Hitters:** batting, steals, extra bases taken, range, double plays, outfield arms, framing,
throwing, blocking and position. **Pitchers:** runs prevented, and a share of entry leverage.

Read before using the total:

* **It has not passed its own test.** The pass rule was written before the build. Through 2023 the
  parts were fitted, and a club's returning players then had to predict 2024 to 2026 wins better
  than last season's run difference. They missed by 8.91 wins a club, the run difference by 8.77.
  ``tools/models/mlb_player_value/pass_rule.json`` has every number.
* **Six parts are left out of the total** by the same rule, because dropping each one did not make
  that prediction worse: extra bases taken, double plays, throwing, blocking, position and leverage
  (:data:`PARTS_LEFT_OUT`). They are still returned as columns.
* **A pitcher's club share holds the team check together.** Next-season prediction chose expected
  runs over runs allowed, so what a staff allowed beyond them, after the fielding we can measure, is
  shared by batters faced. Clubs' pitching and fielding runs then equal their runs allowed by
  construction; the batting side is the real test of that check.
* **Before 2015 there is no fielding part**, so those seasons come back under different names
  (``..._no_fielding``) and don't belong on a leaderboard with 2015 on.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Optional, Union

import numpy as np
import polars as pl

from sportsdataverse.mlb.mlb_baserunning import (
    _advancement_runs,
    _expected_for_an_average_runner,
    advancement_opportunities,
)
from sportsdataverse.mlb.mlb_catcher_framing import _score_takes
from sportsdataverse.mlb.mlb_fielding_oaa import _score_balls_in_play
from sportsdataverse.mlb.mlb_run_expectancy import mlb_run_expectancy_matrix, pbp_base_out_states
from sportsdataverse.mlb.mlb_run_values import RUN_VALUES

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "mlb_event_run_values",
    "mlb_park_run_factors",
    "mlb_player_value",
    "mlb_player_value_parts",
    "mlb_runs_per_win",
    "retrosheet_fielding_time",
]

# ---- fitted constants: tools/models/mlb_player_value/fit_and_score.py, seasons through 2023 only ----

#: Runs per 5,400 plate appearances in the field (about a full season) by position, 0 the designated
#: hitter: the same players' fielding runs at two positions within three seasons, 2015 to 2023.
#: Standard errors from resampling players are 0.3 to 0.8, and 2.2 at catcher.
POSITION_RUNS = {0: -3.3, 2: 2.6, 3: -3.0, 4: -1.1, 5: -0.6, 6: 3.1, 7: -1.8, 8: 4.3, 9: -0.3}
#: Games of an average park added to each park's three seasons; best next-season error of 0 to 400.
PARK_PRIOR_GAMES = 80.0
#: ``win% = rs^z / (rs^z + ra^z)`` with ``z = runs per game ^ RUN_EXPONENT``, club seasons 1988 to 2023.
RUN_EXPONENT = 0.275
#: Weight on a pitcher's own runs allowed against expected runs. Next-season correlation falls from
#: 0.324 at 0 to 0.238 at 1.
RUNS_ALLOWED_WEIGHT = 0.0

HITTER_PARTS = (
    "batting",
    "steals",
    "extra_bases",
    "range",
    "double_plays",
    "arm",
    "framing",
    "throwing",
    "blocking",
    "position",
)
PITCHER_PARTS = ("pitching", "leverage")
ALL_PARTS = HITTER_PARTS + PITCHER_PARTS
#: Parts that failed the pass rule: shown, not added.
PARTS_LEFT_OUT = ("extra_bases", "double_plays", "throwing", "blocking", "position", "leverage")
_TOTAL = tuple(p for p in ALL_PARTS if p not in PARTS_LEFT_OUT)
_NO_FIELDING = ("batting", "steals", "extra_bases", "position", "pitching")

_FULL_SEASON_PA = 5400.0
_REGULARS = {"hitter": 13, "pitcher": 12}
_POOLED_SEASONS = 5
_Z80 = 1.2816
_PA = ["game_pk", "at_bat_index"]
_HALF = ["game_pk", "inning", "half_inning"]
_WHO = ["season", "game_pk", "player_id", "team_id"]
#: Endings that are not the batter's plate appearance: the inning ended on the bases.
_NOT_BATTING = (
    "caught_stealing|pickoff|stolen_base|wild_pitch|passed_ball|balk|other_out|other_advance|defensive_indiff"
    "|runner_double_play|cs_double_play|game_advisory|ejection|runner_placed|substitution|^error$"
)
_STEAL = r"^r_(stolen_base|caught_stealing|pickoff_caught_stealing)_"
_FIELDERS = {
    "pitcher": 1,
    "catcher": 2,
    "first baseman": 3,
    "second baseman": 4,
    "third baseman": 5,
    "shortstop": 6,
    "left fielder": 7,
    "center fielder": 8,
    "right fielder": 9,
}
#: Who turns the double play when each infielder fields the ball.
_PIVOT = {1: 6, 2: 6, 3: 6, 4: 6, 5: 4, 6: 4}
_DOUBLE_PLAY_PRIOR = 20
#: Edges of pitch height under the zone, in zone heights, for the blocking expectation.
_DEPTH_EDGES = [-1.5, -1.0, -0.75, -0.5, -0.25, 0.0, 0.25]
_STATSAPI_NAMES = {
    "game_pk": "game_id",
    "inning": "about_inning",
    "half_inning": "about_half_inning",
    "at_bat_index": "about_at_bat_index",
    "outs": "count_outs",
    "home_score": "result_home_score",
    "away_score": "result_away_score",
    "post_on_first_id": "matchup_post_on_first_id",
    "post_on_second_id": "matchup_post_on_second_id",
    "post_on_third_id": "matchup_post_on_third_id",
}
_LEVERAGE_KEY = ["inning_capped", "half", "base_state", "outs_start", "score_diff_bucket"]
_PARTS_SCHEMA = {
    "season": pl.Int64,
    "game_pk": pl.Int64,
    "player_id": pl.Int64,
    "team_id": pl.Int64,
    "part": pl.Utf8,
    "runs": pl.Float64,
    "opportunities": pl.Float64,
}


def _out(df: pl.DataFrame, return_as_pandas: bool) -> Union[pl.DataFrame, "pd.DataFrame"]:
    return df.to_pandas() if return_as_pandas else df


def _final_games(schedule: pl.DataFrame) -> pl.DataFrame:
    """Regular-season games played to a result. A postponed game's ``abstract_state`` is Final too."""
    return (
        schedule.filter(
            (pl.col("game_type") == "R") & pl.col("detailed_state").str.contains("^(Final|Completed Early|Game Over)")
        )
        .drop_nulls(["home_score", "away_score"])
        .unique("game_pk", keep="last", maintain_order=True)
        .with_columns(pl.col("season", "game_pk", "venue_id", "home_team_id", "away_team_id").cast(pl.Int64))
    )


def _league_zero(value: str, by: str) -> pl.Expr:
    """``value`` less the season's average per ``by``, so that the season adds to zero."""
    return pl.col(value) - pl.col(by) * (pl.col(value).sum() / pl.col(by).sum()).over("season")


def _part(
    df: pl.DataFrame, player: str, team: str, name: str, runs: str = "v", n: Optional[pl.Expr] = None
) -> pl.DataFrame:
    """Runs and opportunities by game, player and club, as rows of the long parts frame."""
    count = pl.len() if n is None else n
    return (
        df.group_by(
            pl.col("season").cast(pl.Int64),
            pl.col("game_pk").cast(pl.Int64),
            pl.col(player).cast(pl.Int64).alias("player_id"),
            pl.col(team).cast(pl.Int64).alias("team_id"),
        )
        .agg(pl.col(runs).sum().cast(pl.Float64).alias("runs"), count.cast(pl.Float64).alias("opportunities"))
        .drop_nulls("player_id")
        .with_columns(pl.lit(name).alias("part"))
        .select(list(_PARTS_SCHEMA))
    )


# ---- plate appearances, event values, parks, runs per win ----


def _placed_on_second(pbp: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """The runner extra innings begin with on second (2020 on), by the half-inning's first play.

    No play puts him there. He is the runner that first play moves off second, or whoever is on base
    after it and isn't its batter.
    """
    moved = runners.filter(pl.col("origin_base") == "2B").group_by(_PA).agg(pl.col("runner_id").first().alias("placed"))
    stayed = [
        pl.when(pl.col(c) != pl.col("batter_id")).then(pl.col(c))
        for c in ("post_on_second_id", "post_on_third_id", "post_on_first_id")
    ]
    return (
        pbp.filter(pl.col("at_bat_index") == pl.col("at_bat_index").min().over(_HALF))
        .join(moved, on=_PA, how="left")
        .select(*_PA, pl.coalesce("placed", *stayed))
        .drop_nulls("placed")
    )


def _plate_appearances(pbp: pl.DataFrame, runners: pl.DataFrame, games: pl.DataFrame) -> pl.DataFrame:
    """One row per play of a final game: who, which clubs, where, base-out state and its run value."""
    pbp = pbp.join(
        games.select("game_pk", "season", "venue_id", "home_team_id", "away_team_id"), on="game_pk", how="inner"
    ).unique(_PA, keep="first", maintain_order=True)
    placed = _placed_on_second(pbp, runners)
    named = (
        pbp.join(placed, on=_PA, how="left", maintain_order="left")
        # How the live feed's frame, which the base states are read from, shows a runner who began on second.
        .with_columns(pl.when(pl.col("placed").is_not_null()).then(pl.lit("{'originBase': '2B'}")).alias("runners"))
        .drop("placed")
        .rename(_STATSAPI_NAMES)
    )
    states = pbp_base_out_states(named).select(
        pl.col("game_id").cast(pl.Int64).alias("game_pk"),
        "at_bat_index",
        "base_state",
        "outs_start",
        "runs_on_play",
        "score_diff",
    )
    matrix = mlb_run_expectancy_matrix(pbp=named).select("base_state", pl.col("outs").alias("outs_start"), "re")
    ending = pbp.select(*_PA, pl.col("event_type").alias("ending"))
    moved = (
        runners.join(ending, on=_PA)
        .filter(pl.col("event_type") != pl.col("ending"))
        .select(_PA)
        .unique()
        .with_columns(pl.lit(True).alias("moved_during"))
    )
    away_bats = pl.col("half_inning") == "top"
    plays = (
        pbp.select(
            *_PA,
            "season",
            "venue_id",
            "inning",
            "half_inning",
            "batter_id",
            "pitcher_id",
            "event_type",
            "description",
            "outs",
            pl.when(away_bats).then("away_team_id").otherwise("home_team_id").alias("bat_team_id"),
            pl.when(away_bats).then("home_team_id").otherwise("away_team_id").alias("field_team_id"),
        )
        .join(states, on=_PA)
        .join(matrix, on=["base_state", "outs_start"], how="left")
        .join(moved, on=_PA, how="left")
        .join(placed, on=_PA, how="left")
        .sort(_PA)
        .with_columns(
            pl.col("moved_during").fill_null(False),
            pl.col("re").shift(-1).over(_HALF).fill_null(0.0).alias("re_after"),
            ~pl.col("event_type").str.contains(_NOT_BATTING).fill_null(True).alias("is_pa"),
            (pl.col("outs") - pl.col("outs_start")).alias("outs_on_play"),
        )
        .with_columns((pl.col("runs_on_play") + pl.col("re_after") - pl.col("re")).alias("run_value"))
    )
    # A pitcher at bat is compared with other pitchers. Someone who bats more than he faces is a hitter.
    faced = plays.group_by(pl.col("pitcher_id").alias("batter_id")).len("bf")
    pitchers = (
        plays.group_by("batter_id")
        .len("pa")
        .join(faced, on="batter_id")
        .filter(pl.col("bf") > pl.col("pa"))
        .with_columns(pl.lit(True).alias("pitcher_batting"))
        .select("batter_id", "pitcher_batting")
    )
    return plays.join(pitchers, on="batter_id", how="left", maintain_order="left").with_columns(
        pl.col("pitcher_batting").fill_null(False)
    )


def _event_values(plays: pl.DataFrame, min_events: int = 25) -> pl.DataFrame:
    """Average run value of each ending. The ninth's bottom half stops at the winning run, so it is left out."""
    counted = plays.filter(
        pl.col("is_pa") & ~pl.col("moved_during") & ~((pl.col("inning") >= 9) & (pl.col("half_inning") == "bottom"))
    )
    each = counted.group_by("season", "event_type").agg(pl.len().cast(pl.Int64).alias("n"), pl.col("run_value").mean())
    rare = (
        each.filter(pl.col("n") < min_events)
        .group_by("season")
        .agg(((pl.col("run_value") * pl.col("n")).sum() / pl.col("n").sum()).alias("rare"))
    )
    return (
        plays.filter("is_pa")
        .select("season", "event_type")
        .unique()
        .join(each, on=["season", "event_type"], how="left")
        .join(rare, on="season", how="left")
        .with_columns(pl.col("n").fill_null(0))
        .select(
            "season",
            "event_type",
            "n",
            pl.when(pl.col("n") < min_events)
            .then(pl.coalesce("rare", pl.lit(0.0)))
            .otherwise("run_value")
            .alias("run_value"),
        )
        .sort("season", "run_value", "event_type")
    )


def mlb_event_run_values(
    pbp: pl.DataFrame, runners: pl.DataFrame, schedule: pl.DataFrame, *, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Average run value of each way a plate appearance can end, in one season's own play.

    The value is the change in run expectancy plus the runs that scored. Plate appearances with a
    steal, wild pitch or pickoff during them are left out, as is the bottom of the ninth on. Endings
    seen fewer than 25 times share one value.

    Args:
        pbp: One season of :func:`load_mlb_pbp`.
        runners: The same season of :func:`load_mlb_runners`.
        schedule: The same season of :func:`load_mlb_schedule`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per season and ending.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | event_type | Utf8 | How the plate appearance ended |
        | n | Int64 | Plate appearances that ended this way and count toward the average |
        | run_value | Float64 | Average runs added |

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_pbp, load_mlb_runners, load_mlb_schedule, mlb_event_run_values
            values = mlb_event_run_values(load_mlb_pbp([2024]), load_mlb_runners([2024]), load_mlb_schedule([2024]))

    See Also:
        mlb_player_value_parts: Uses these values for batting.
    """
    return _out(_event_values(_plate_appearances(pbp, runners, _final_games(schedule))), return_as_pandas)


def mlb_runs_per_win(
    schedule: pl.DataFrame, *, exponent: float = RUN_EXPONENT, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Runs that buy one win at each season's scoring level.

    Args:
        schedule: One or more seasons of :func:`load_mlb_schedule`.
        exponent: Power on runs per game in the run-to-win curve. The default was fitted on club
            seasons 1988 to 2023.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per season.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | runs_per_game | Float64 | Both clubs' runs per game |
        | runs_per_win | Float64 | Runs that buy one win for an average club |

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_schedule, mlb_runs_per_win
            mlb_runs_per_win(load_mlb_schedule([2023, 2024]))

    See Also:
        mlb_player_value: Divides runs by this.
    """
    out = (
        _final_games(schedule)
        .group_by("season")
        .agg((pl.col("home_score") + pl.col("away_score")).mean().alias("runs_per_game"))
        .with_columns((2 * pl.col("runs_per_game") ** (1 - exponent)).alias("runs_per_win"))
        .sort("season")
    )
    return _out(out, return_as_pandas)


def mlb_park_run_factors(
    schedule: pl.DataFrame,
    *,
    seasons_back: int = 3,
    prior_games: float = PARK_PRIOR_GAMES,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Runs scored in each park against its clubs' road games, pulled toward 1.

    Args:
        schedule: Seasons of :func:`load_mlb_schedule`. Each season uses itself and the
            ``seasons_back - 1`` before it, as far as they are in the frame.
        seasons_back: Seasons in each factor.
        prior_games: Games of an average park added to each one.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per season and park used that season.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | venue_id | Int64 | MLB venue id |
        | games | Int64 | Games in the window |
        | park_factor | Float64 | Runs against an average park, 1 is average |

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_schedule, mlb_park_run_factors
            mlb_park_run_factors(load_mlb_schedule([2022, 2023, 2024]))

    See Also:
        mlb_player_value_parts: Adjusts batting and pitching with these.
    """
    games = _final_games(schedule).with_columns((pl.col("home_score") + pl.col("away_score")).alias("runs"))
    home = games.group_by("season", "venue_id", pl.col("home_team_id").alias("team_id")).agg(
        pl.len().cast(pl.Int64).alias("games"), pl.col("runs").sum()
    )
    road = games.group_by("season", pl.col("away_team_id").alias("team_id")).agg(pl.col("runs").mean().alias("road"))
    base = home.join(road, on=["season", "team_id"]).with_columns(
        (pl.col("road") * pl.col("games")).alias("average_park")
    )
    frames = []
    for season in base["season"].unique().sort():
        window = base.filter(pl.col("season").is_between(season - seasons_back + 1, season))
        clubs = window["team_id"].n_unique()
        ratio = pl.col("runs") / pl.col("average_park")
        frames.append(
            window.group_by("venue_id")
            .agg(pl.col("games", "runs", "average_park").sum())
            .join(base.filter(pl.col("season") == season).select("venue_id").unique(), on="venue_id")
            # Road games are played in every park but the club's own, so the average they give is a little off.
            .with_columns((ratio * clubs / (clubs - 1 + ratio)).alias("raw"))
            .select(
                pl.lit(season, dtype=pl.Int64).alias("season"),
                "venue_id",
                "games",
                ((pl.col("raw") * pl.col("games") + prior_games) / (pl.col("games") + prior_games)).alias(
                    "park_factor"
                ),
            )
        )
    schema = {"season": pl.Int64, "venue_id": pl.Int64, "games": pl.Int64, "park_factor": pl.Float64}
    out = pl.concat(frames).sort("season", "venue_id") if frames else pl.DataFrame(schema=schema)
    return _out(out, return_as_pandas)


# ---- batting and running ----


def _batting(plays: pl.DataFrame, values: pl.DataFrame, parks: pl.DataFrame) -> pl.DataFrame:
    """Event values less the park's extra runs, against the league (pitchers at bat against pitchers)."""
    runs_per_pa = plays["runs_on_play"].sum() / plays["is_pa"].sum()
    scored = (
        plays.filter("is_pa")
        .drop("run_value")
        .join(values.select("season", "event_type", "run_value"), on=["season", "event_type"], how="left")
        .join(parks.select("season", "venue_id", "park_factor"), on=["season", "venue_id"], how="left")
        .with_columns((pl.col("run_value") - (pl.col("park_factor").fill_null(1.0) - 1) * runs_per_pa).alias("v"))
        .with_columns(pl.col("v") - pl.col("v").mean().over("season", "pitcher_batting"))
    )
    # Pitchers at bat earn no replacement runs: they are not in the line-up for their bats.
    return _part(scored, "batter_id", "bat_team_id", "batting", n=(~pl.col("pitcher_batting")).sum())


def _steals(plays: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """Steals and times caught, against the league's rate per time reaching first."""
    caught = pl.col("movement_reason").str.contains("caught")
    tried = (
        runners.filter(pl.col("movement_reason").str.contains(_STEAL))
        .join(plays.select(*_PA, "season", "bat_team_id"), on=_PA)
        .select(
            "season",
            "game_pk",
            "runner_id",
            "bat_team_id",
            pl.when(caught).then(RUN_VALUES["cs"]).otherwise(RUN_VALUES["sb"]).alias("v"),
            pl.lit(0.0).alias("on_first"),
        )
    )
    reached = plays.filter(pl.col("event_type").is_in(["single", "walk", "intent_walk", "hit_by_pitch"])).select(
        "season",
        "game_pk",
        pl.col("batter_id").alias("runner_id"),
        "bat_team_id",
        pl.lit(0.0).alias("v"),
        pl.lit(1.0).alias("on_first"),
    )
    both = pl.concat([tried, reached], how="vertical_relaxed").with_columns(_league_zero("v", "on_first"))
    return _part(both, "runner_id", "bat_team_id", "steals", n=pl.col("on_first").sum())


def _advancement_frame(plays: pl.DataFrame, pbp: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """The plays in the two-rows-per-plate-appearance shape :func:`advancement_opportunities` reads.

    The first row has the runners as the plate appearance began, the second as its last pitch was
    thrown, after any steal, wild pitch or pickoff during it.
    """
    on = {"first": "on_1b", "second": "on_2b", "third": "on_3b"}
    bases = {"1B": "on_1b", "2B": "on_2b", "3B": "on_3b"}
    after = pbp.select(*_PA, *[f"post_on_{n}_id" for n in on]).unique(_PA, keep="first")
    start = (
        plays.select(*_PA, "inning", "half_inning", "event_type", "batter_id", "outs_start", "description", "placed")
        .join(after, on=_PA)
        .sort(_PA)
        .with_columns(pl.col(f"post_on_{n}_id").shift(1).over(_HALF).alias(c) for n, c in on.items())
        .with_columns(pl.coalesce("on_2b", "placed"))
    )
    moves = runners.join(plays.select(*_PA, pl.col("event_type").alias("ending")), on=_PA)
    during = pl.col("event_type") != pl.col("ending")
    landed = moves.filter(during).group_by(*_PA, "runner_id", maintain_order=True).agg(pl.col("end_base").last())
    runs = moves.filter(~during & (pl.col("end_base") == "score")).group_by(_PA).len("runs")
    end = start.join(runs, on=_PA, how="left")
    for base, column in bases.items():
        left = landed.select(*_PA, pl.col("runner_id").alias(column), pl.lit(True).alias(f"left_{column}"))
        arrived = (
            landed.filter(pl.col("end_base") == base)
            .unique(_PA, keep="last")
            .select(*_PA, pl.col("runner_id").alias(f"new_{column}"))
        )
        end = end.join(left, on=[*_PA, column], how="left").join(arrived, on=_PA, how="left")
    end = end.with_columns(
        pl.coalesce(f"new_{c}", pl.when(pl.col(f"left_{c}").is_null()).then(pl.col(c))).alias(c) for c in bases.values()
    )
    common = [
        "game_pk",
        (pl.col("at_bat_index") + 1).alias("at_bat_number"),
        pl.col("batter_id").alias("batter"),
        *bases.values(),
        "inning",
        pl.col("half_inning").alias("inning_topbot"),
        pl.col("outs_start").alias("outs_when_up"),
        pl.lit(0).alias("bat_score"),
        pl.lit(None, dtype=pl.Float64).alias("hit_distance_sc"),
    ]
    text = pl.col("description").str.split(". ").list.first()
    first_pitch = start.select(
        *common,
        pl.lit(1).alias("pitch_number"),
        pl.lit(0).alias("post_bat_score"),
        *[pl.lit(None, dtype=pl.Utf8).alias(c) for c in ("events", "des", "bb_type")],
        pl.lit(None, dtype=pl.Int64).alias("hit_location"),
    )
    last_pitch = end.select(
        *common,
        pl.lit(2).alias("pitch_number"),
        pl.col("runs").fill_null(0).cast(pl.Int32).alias("post_bat_score"),
        pl.col("event_type").alias("events"),
        pl.col("description").alias("des"),
        pl.when(text.str.contains("flies|sacrifice fly|fly ball"))
        .then(pl.lit("fly_ball"))
        .when(text.str.contains("lines|line drive"))
        .then(pl.lit("line_drive"))
        .alias("bb_type"),
        text.str.extract(rf"\b({'|'.join(_FIELDERS)})\b")
        .replace_strict(_FIELDERS, default=None, return_dtype=pl.Int64)
        .alias("hit_location"),
    )
    return pl.concat([first_pitch, last_pitch], how="vertical_relaxed")


def _extra_bases(plays: pl.DataFrame, pbp: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """One row per chance to take an extra base, with runs (``v``) above an average runner's."""
    chances = _expected_for_an_average_runner(
        advancement_opportunities(_advancement_frame(plays, pbp, runners)).with_columns(_advancement_runs())
    )
    return (
        chances.with_columns(
            (pl.col("runs") - pl.col("expected_runs")).alias("v"),
            (pl.col("at_bat_number") - 1).cast(pl.Int64).alias("at_bat_index"),
        )
        .join(plays.select(*_PA, "season", "bat_team_id", "field_team_id"), on=_PA)
        .with_columns(pl.col("v") - pl.col("v").mean().over("season"))
    )


# ---- fielding (tracking seasons) ----


def _range_and_double_plays(
    plays: pl.DataFrame, values: pl.DataFrame, pitches: pl.DataFrame, min_fit: int
) -> list[pl.DataFrame]:
    """Outs above average at each position's own runs per out, and double plays above expected."""
    ends = plays.select(*_PA, "season", "field_team_id", "event_type").join(
        values.select("season", "event_type", "run_value"), on=["season", "event_type"], how="left"
    )
    scored, _ = _score_balls_in_play(
        pitches.filter(pl.col("events").is_not_null()).drop("season", strict=False),
        l2=1e-4,
        min_fit=min_fit,
        season_type="regular",
        stacklevel=4,
    )
    balls = scored.with_columns(pl.col("fielder_id").cast(pl.Int64)).join(ends, on=_PA)
    is_out = pl.col("is_out") == 1
    cost = balls.group_by("position").agg(
        (pl.col("run_value").filter(~is_out).mean() - pl.col("run_value").filter(is_out).mean()).alias("runs_per_out")
    )
    balls = (
        balls.join(cost, on="position")
        .with_columns((pl.col("out_gain") * pl.col("runs_per_out").fill_null(0.0)).alias("v"))
        .with_columns(pl.col("v") - pl.col("v").mean().over("position"))
    )
    value_of = dict(values.group_by("event_type").agg(pl.col("run_value").mean()).iter_rows())
    worth = value_of.get("force_out", 0.0) - value_of.get("grounded_into_double_play", 0.0)
    cell = ["position", "speed", "direction"]
    turned = (
        balls.filter(
            (pl.col("bb_type") == "ground_ball")
            & pl.col("on_1b").is_not_null()
            & (pl.col("outs_when_up").cast(pl.Int64) < 2)
            & (pl.col("position") <= 6)
            & is_out
        )
        .with_columns(
            pl.col("events").str.contains("double_play").cast(pl.Float64).alias("dp"),
            (pl.col("launch_speed").fill_null(85.0) / 10).floor().alias("speed"),
            (pl.col("spray_angle") / 0.15).floor().alias("direction"),
        )
        .with_columns(
            (
                (pl.col("dp").sum().over(cell) + _DOUBLE_PLAY_PRIOR * pl.col("dp").mean().over("position"))
                / (pl.len().over(cell) + _DOUBLE_PLAY_PRIOR)
            ).alias("expected")
        )
        .with_columns(((pl.col("dp") - pl.col("expected")) * worth / 2).alias("v"))
        .with_columns(pl.col("v") - pl.col("v").mean())
    )
    pivot = pl.coalesce(*[pl.when(pl.col("position") == at).then(pl.col(f"fielder_{to}")) for at, to in _PIVOT.items()])
    shared = pl.concat(
        [
            turned.select("season", "game_pk", "field_team_id", who.cast(pl.Int64).alias("fielder"), "v")
            for who in (pl.col("fielder_id"), pivot)
        ]
    )
    return [
        _part(balls, "fielder_id", "field_team_id", "range"),
        _part(shared, "fielder", "field_team_id", "double_plays"),
    ]


def _arms(chances: pl.DataFrame, last: pl.DataFrame) -> pl.DataFrame:
    """What runners gained on balls to an outfielder, turned around and zeroed at each position."""
    spots = (7, 8, 9)
    at = chances.filter(pl.col("hit_location").is_in(spots)).join(
        last.select(*_PA, *[f"fielder_{p}" for p in spots]), on=_PA
    )
    who = pl.coalesce(*[pl.when(pl.col("hit_location") == p).then(pl.col(f"fielder_{p}")) for p in spots])
    scored = at.with_columns(
        who.cast(pl.Int64).alias("fielder"),
        (pl.col("v").mean().over("season", "hit_location") - pl.col("v")).alias("v"),
    )
    return _part(scored, "fielder", "field_team_id", "arm")


def _catching(
    plays: pl.DataFrame, runners: pl.DataFrame, pitches: pl.DataFrame, last: pl.DataFrame
) -> list[pl.DataFrame]:
    """Framing, throwing and blocking runs by catcher and game."""
    club = plays.select(*_PA, "season", "field_team_id")
    takes = _score_takes(pitches, season_type="regular", shadow_lo=0.1, shadow_hi=0.9)
    framed = takes.select(*_PA, "catcher_id", pl.col("framing_run").alias("v")).join(club, on=_PA)
    behind = club.join(last.select(*_PA, pl.col("fielder_2").cast(pl.Int64).alias("catcher")), on=_PA)
    reason = pl.col("movement_reason")
    thrown = (
        runners.with_columns(
            reason.str.extract("^r_(stolen_base|caught_stealing)_", 1).alias("outcome"),
            reason.str.extract("_(2b|3b|home)$", 1).alias("base"),
        )
        .drop_nulls("outcome")
        .join(behind, on=_PA)
        .with_columns((pl.col("outcome") == "caught_stealing").cast(pl.Float64).alias("caught"))
        .with_columns(
            (
                (pl.col("caught") - pl.col("caught").mean().over("season", "base"))
                * (RUN_VALUES["sb"] - RUN_VALUES["cs"])
            ).alias("v")
        )
    )
    # Statcast's play text names about one wild pitch or passed ball in twenty, so they are counted from the runners.
    depth = (pl.col("plate_z") - pl.col("sz_bot")) / (pl.col("sz_top") - pl.col("sz_bot"))
    bins = [f"depth_{i}" for i in range(len(_DEPTH_EDGES) + 1)]
    faced = (
        pitches.filter(pl.any_horizontal(pl.col("on_1b", "on_2b", "on_3b").is_not_null()))
        .select(*_PA, depth.alias("depth"))
        .drop_nulls()
        .with_columns(pl.sum_horizontal(pl.col("depth") > edge for edge in _DEPTH_EDGES).alias("bin"))
        .group_by(_PA)
        .agg((pl.col("bin") == i).sum().cast(pl.Float64).alias(name) for i, name in enumerate(bins))
    )
    loose = (
        runners.filter(pl.col("event_type").is_in(["wild_pitch", "passed_ball"]))
        .group_by(*_PA, "runner_id")
        .len("loose")
        .group_by(_PA)
        .agg(pl.col("loose").max())
    )
    blocks = (
        faced.join(behind, on=_PA)
        .join(loose, on=_PA, how="left")
        .with_columns(pl.col("loose").fill_null(0).cast(pl.Float64))
        .sort(_PA)
    )
    seen, got_by = blocks.select(bins).to_numpy(), blocks["loose"].to_numpy()
    rate = np.clip(np.linalg.lstsq(seen, got_by, rcond=None)[0], 0.0, 1.0)
    blocks = blocks.with_columns(pl.Series("v", (seen @ rate - got_by) * RUN_VALUES["wp_pb"])).with_columns(
        pl.col("v") - pl.col("v").mean()
    )
    return [
        _part(framed, "catcher_id", "field_team_id", "framing"),
        _part(thrown, "catcher", "field_team_id", "throwing"),
        _part(blocks, "catcher", "field_team_id", "blocking"),
    ]


def _fielding_time(plays: pl.DataFrame, last: pl.DataFrame) -> pl.DataFrame:
    """Plate appearances in the field by game and position; a hitter who never fielded counts as position 0."""
    spots = [f"fielder_{i}" for i in range(2, 10)]
    fielded = (
        plays.select(*_PA, "season", "field_team_id")
        .join(last.select(*_PA, *[pl.col(c).cast(pl.Int64) for c in spots]), on=_PA)
        .unpivot(index=["season", "game_pk", "field_team_id"], on=spots, value_name="player_id")
        .drop_nulls("player_id")
        .group_by(
            "season",
            "game_pk",
            "player_id",
            pl.col("field_team_id").alias("team_id"),
            pl.col("variable").str.slice(8).cast(pl.Int64).alias("position"),
        )
        .agg(pl.len().cast(pl.Float64).alias("time"))
    )
    return pl.concat([fielded, _designated_hitters(plays, fielded)])


def _designated_hitters(plays: pl.DataFrame, fielded: pl.DataFrame) -> pl.DataFrame:
    """Hitters with no time in the field that game, at nine plate appearances of game per one of theirs."""
    return (
        plays.filter(pl.col("is_pa") & ~pl.col("pitcher_batting"))
        .group_by("season", "game_pk", pl.col("batter_id").alias("player_id"), pl.col("bat_team_id").alias("team_id"))
        .agg((pl.len() * 9.0).alias("time"))
        .join(fielded, on=["game_pk", "player_id"], how="anti")
        .select("season", "game_pk", "player_id", "team_id", pl.lit(0, dtype=pl.Int64).alias("position"), "time")
    )


def _position(time: pl.DataFrame) -> pl.DataFrame:
    rate = pl.col("position").replace_strict(POSITION_RUNS, default=None, return_dtype=pl.Float64)
    scored = (
        time.with_columns((rate * pl.col("time") / _FULL_SEASON_PA).alias("v"))
        .drop_nulls("v")
        .with_columns(_league_zero("v", "time"))
    )
    return _part(scored, "player_id", "team_id", "position", n=pl.col("time").sum())


# ---- pitching ----


def _pitcher_games(
    plays: pl.DataFrame, runners: pl.DataFrame, parks: pl.DataFrame, values: pl.DataFrame
) -> pl.DataFrame:
    """One row per pitcher and game: batters, outs, and runs (``allowed``) prevented against the league.

    Runs go to the pitcher the scorer charges, not the one on the mound when they scored.
    """
    valued = plays.join(
        values.select("season", "event_type", pl.col("run_value").alias("event_value")),
        on=["season", "event_type"],
        how="left",
    )
    by_batter = dict(valued.filter("is_pa").group_by("pitcher_batting").agg(pl.col("event_value").mean()).iter_rows())
    easier = by_batter.get(True, 0.0) - by_batter.get(False, 0.0) if True in by_batter else 0.0
    charged = (
        runners.filter(pl.col("end_base") == "score")
        .group_by("game_pk", pl.col("responsible_pitcher_id").alias("player_id"))
        .len("runs")
    )
    games = (
        valued.group_by(
            "season",
            "game_pk",
            "venue_id",
            pl.col("pitcher_id").alias("player_id"),
            pl.col("field_team_id").alias("team_id"),
        )
        .agg(
            pl.col("is_pa").sum().cast(pl.Float64).alias("bf"),
            pl.col("outs_on_play").sum().cast(pl.Float64).alias("outs"),
            (pl.col("pitcher_batting") & pl.col("is_pa")).sum().alias("pitchers_faced"),
            pl.col("at_bat_index").min().alias("entered"),
        )
        .join(charged, on=["game_pk", "player_id"], how="left")
        .join(parks.select("season", "venue_id", "park_factor"), on=["season", "venue_id"], how="left")
        .with_columns(
            pl.col("runs").fill_null(0),
            pl.col("park_factor").fill_null(1.0),
            (pl.col("entered") == pl.col("entered").min().over("game_pk", "team_id")).alias("started"),
        )
    )
    per_out = games["runs"].sum() / games["outs"].sum()
    average = pl.col("outs") * per_out * pl.col("park_factor") + pl.col("pitchers_faced") * easier
    return games.with_columns((average - pl.col("runs")).alias("allowed")).with_columns(_league_zero("allowed", "outs"))


def _contact_by_game(plays: pl.DataFrame, values: pl.DataFrame, last: pl.DataFrame) -> pl.DataFrame:
    """Runs a pitcher's strikeouts, walks and contact were worth each game. Only its spread is used."""
    ends = (
        plays.filter("is_pa")
        .select(*_PA, "season", "event_type", pl.col("pitcher_id").alias("player_id"))
        .join(values.select("season", "event_type", "run_value"), on=["season", "event_type"], how="left")
        .join(last.select(*_PA, "estimated_woba_using_speedangle", "woba_value", "woba_denom"), on=_PA)
        .drop_nulls("woba_value")
    )
    slope = ends.select(pl.cov("woba_value", "run_value") / pl.col("woba_value").var()).item() or 0.0
    expected = pl.coalesce("estimated_woba_using_speedangle", "woba_value") * pl.col("woba_denom").fill_null(0)
    return ends.group_by("game_pk", "player_id").agg((-slope * expected.sum()).alias("contact"))


def _pitching(
    games: pl.DataFrame,
    fielding: pl.DataFrame,
    expected_era: pl.DataFrame,
    contact: pl.DataFrame,
    plays: pl.DataFrame,
    leverage: pl.DataFrame,
) -> list[pl.DataFrame]:
    """Expected runs, the club's share of what they miss, and half credit for the leverage entered."""
    behind = fielding.group_by("game_pk", "team_id").agg(pl.col("runs").sum().alias("fielding"))
    era = expected_era.select(
        pl.col("season").cast(pl.Int64), pl.col("pitcher").cast(pl.Int64).alias("player_id"), "x_era"
    )
    outs = pl.col("outs")
    league_era = ((pl.col("x_era") * outs).sum() / outs.filter(pl.col("x_era").is_not_null()).sum()).over("season")
    me = ["season", "player_id"]
    lines = (
        games.join(behind, on=["game_pk", "team_id"], how="left")
        .join(era, on=me, how="left")
        .join(contact, on=["game_pk", "player_id"], how="left")
        .with_columns(
            (
                pl.col("allowed")
                - pl.col("fielding").fill_null(0.0) * pl.col("bf") / pl.col("bf").sum().over("game_pk", "team_id")
            ).alias("allowed"),
            ((league_era - pl.col("x_era")) * outs / 27).fill_null(0.0).alias("expected"),
            pl.col("contact").fill_null(0.0),
        )
        .with_columns(_league_zero("allowed", "outs"), _league_zero("expected", "outs"))
    )
    club = ["season", "team_id"]
    share = (pl.col("allowed") - pl.col("expected")).sum().over(club) * pl.col("bf") / pl.col("bf").sum().over(club)
    own = RUNS_ALLOWED_WEIGHT
    # ``expected`` spreads a season evenly over his outs. ``swing`` is how each game's contact differed from that:
    # it adds to zero over his time with a club, so it changes the range and no total. A pitcher who got no out has none.
    stint = [*me, "team_id"]
    even_contact = pl.col("contact").sum().over(stint) * outs / outs.sum().over(stint)
    swing = pl.when(outs.sum().over(stint) > 0).then(pl.col("contact") - even_contact).otherwise(0.0)
    lines = lines.with_columns(
        (own * pl.col("allowed") + (1 - own) * (pl.col("expected") + share)).alias("v"),
        ((1 - own) * swing).alias("swing"),
    )
    state = plays.select(
        *_PA,
        pl.col("inning").cast(pl.Int64).clip(1, 9).alias("inning_capped"),
        pl.col("half_inning").alias("half"),
        "base_state",
        pl.col("outs_start").cast(pl.Int64),
        pl.col("score_diff").cast(pl.Int64).clip(-6, 6).alias("score_diff_bucket"),
    ).join(leverage.select(*_LEVERAGE_KEY, "leverage_index"), on=_LEVERAGE_KEY, how="left")
    entry = state.select("game_pk", pl.col("at_bat_index").alias("entered"), "leverage_index")
    half_credit = (1 + pl.when("started").then(1.0).otherwise(pl.col("leverage_index").fill_null(1.0))) / 2
    lines = (
        lines.join(entry, on=["game_pk", "entered"], how="left")
        .with_columns((pl.col("v") * (half_credit - 1)).alias("extra"))
        .with_columns(_league_zero("extra", "outs"), pl.col("v") + pl.col("swing"))
    )
    faced = pl.col("bf").sum()
    return [
        _part(lines, "player_id", "team_id", "pitching", n=faced),
        _part(lines, "player_id", "team_id", "leverage", runs="extra", n=faced),
    ]


# ---- the public functions ----


def retrosheet_fielding_time(
    fielding: pl.DataFrame,
    register: pl.DataFrame,
    pbp: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Time at each position by game from Retrosheet, for seasons before Statcast names the fielders.

    Anything built from this must carry Retrosheet's notice (``RETROSHEET_NOTICE``).

    Args:
        fielding: One season of :func:`load_mlb_retrosheet_fielding`.
        register: :func:`load_mlb_chadwick_register`, for ``key_retro`` and ``key_mlbam``.
        pbp: The same season of :func:`load_mlb_pbp`.
        schedule: The same season of :func:`load_mlb_schedule`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per game, player and position. Pitchers are left out.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | game_pk | Int64 | MLB game id |
        | player_id | Int64 | MLB player id |
        | team_id | Int64 | MLB club id |
        | position | Int64 | Scorer's position number, 2 to 9 |
        | time | Float64 | Plate appearances in the field, at 38 for each 27 outs |

    Example:
        Quick start::

            from sportsdataverse import mlb
            time = mlb.retrosheet_fielding_time(
                mlb.load_mlb_retrosheet_fielding([1995]),
                mlb.load_mlb_chadwick_register(),
                mlb.load_mlb_pbp([1995]),
                mlb.load_mlb_schedule([1995]),
            )

    See Also:
        mlb_player_value_parts: Takes this as ``fielding_time``.
    """
    ids = register.select(
        pl.col("key_retro").alias("id"), pl.col("key_mlbam").cast(pl.Int64, strict=False).alias("player_id")
    ).drop_nulls()
    rows = (
        fielding.filter(
            (pl.col("gametype") == "regular") & (pl.col("stattype") == "value") & pl.col("d_pos").is_between(2, 9)
        )
        .join(ids, on="id")
        .with_columns(
            pl.col("gid").str.slice(3, 8).alias("day"), pl.col("gid").str.slice(11, 1).cast(pl.Int64).alias("game_no")
        )
    )
    games = _final_games(schedule)
    away_bats = pl.col("half_inning") == "top"
    batted = (
        pbp.join(
            games.select("game_pk", "season", "game_date", "home_team_id", "away_team_id", "game_number"), on="game_pk"
        )
        .select(
            "season",
            "game_pk",
            pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.replace_all("-", "").alias("day"),
            pl.col("game_number").cast(pl.Int64),
            pl.col("batter_id").alias("player_id"),
            pl.when(away_bats).then("away_team_id").otherwise("home_team_id").alias("team_id"),
        )
        .unique()
    )
    # Retrosheet names a game by park and day. The players who batted in it say which MLB game and club it is.
    matched = rows.join(batted, on=["day", "player_id"]).filter(
        (pl.col("game_no") == 0) | (pl.col("game_no") == pl.col("game_number"))
    )
    key = (
        matched.group_by("gid", "team", "season", "game_pk", "team_id")
        .len()
        .sort("len", "game_pk", descending=[True, False])
        .unique(["gid", "team"], keep="first", maintain_order=True)
        .drop("len")
    )
    # Retrosheet counts outs in the field; a club faces about 38 batters per 27 outs.
    out = (
        rows.drop("season", strict=False)
        .join(key, on=["gid", "team"])
        .group_by("season", "game_pk", "player_id", "team_id", pl.col("d_pos").cast(pl.Int64).alias("position"))
        .agg((pl.col("d_ifouts").cast(pl.Float64).sum() * 38 / 27).alias("time"))
        .filter(pl.col("time") > 0)
        .sort("game_pk", "team_id", "position", "player_id")
    )
    return _out(out, return_as_pandas)


def _fielding_and_pitching(
    plays: pl.DataFrame,
    runners: pl.DataFrame,
    pitches: pl.DataFrame,
    *,
    values: pl.DataFrame,
    chances: pl.DataFrame,
    pitcher_games: pl.DataFrame,
    expected_era: pl.DataFrame,
    leverage: pl.DataFrame,
    min_fit: int,
) -> list[pl.DataFrame]:
    """The parts that need the season's pitches: fielding, position and pitching."""
    season = plays["season"][0]
    pitches = pitches.filter(pl.col("game_type") == "R").with_columns(
        pl.col("game_pk").cast(pl.Int64),
        (pl.col("at_bat_number") - 1).cast(pl.Int64).alias("at_bat_index"),
        pl.col("pitcher").alias("fielder_1"),
    )
    if pitches.is_empty():
        raise ValueError("pitches hold no regular-season rows")
    # Sorted because the fitted models stop at slightly different places when rows change order.
    pitches = pitches.sort([*_PA, "pitch_number"])
    last = pitches.unique(_PA, keep="last", maintain_order=True)
    fielding = [
        *_range_and_double_plays(plays, values, pitches, min_fit),
        _arms(chances, last),
        *_catching(plays, runners, pitches, last),
    ]
    pitching = _pitching(
        pitcher_games,
        pl.concat(fielding),
        expected_era.filter(pl.col("season") == season),
        _contact_by_game(plays, values, last),
        plays,
        leverage.filter(pl.col("season") == season) if "season" in leverage.columns else leverage,
    )
    return [*fielding, _position(_fielding_time(plays, last)), *pitching]


def mlb_player_value_parts(
    pbp: pl.DataFrame,
    runners: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    pitches: Optional[pl.DataFrame] = None,
    expected_era: Optional[pl.DataFrame] = None,
    leverage: Optional[pl.DataFrame] = None,
    fielding_time: Optional[pl.DataFrame] = None,
    min_fit: int = 50,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """One season's value parts, in runs against the league average, by player and game.

    With ``pitches`` (2015 on) every part is measured. Without them there is no fielding, and
    pitchers get runs allowed only, park adjusted.

    Args:
        pbp: One season of :func:`load_mlb_pbp`.
        runners: The same season of :func:`load_mlb_runners`, in its own order: a runner's moves within a
            plate appearance have no number, so their row order is the order they happened.
        schedule: :func:`load_mlb_schedule` for the season, and the two before it for park factors.
        pitches: The season's pitches (:func:`load_mlb_statcast`). Needs ``expected_era`` and ``leverage``.
        expected_era: The season's :func:`load_mlb_xera`.
        leverage: The season's :func:`load_mlb_leverage_index`.
        fielding_time: Output of :func:`retrosheet_fielding_time`, for ``position`` without ``pitches``.
        min_fit: Fewest balls in play the range model is fitted on, as in :func:`mlb_fielding_oaa`.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per game, player, club and part.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | game_pk | Int64 | MLB game id |
        | player_id | Int64 | MLB player id |
        | team_id | Int64 | MLB club id |
        | part | Utf8 | Part name |
        | runs | Float64 | Runs above average; each part adds to zero over the season |
        | opportunities | Float64 | Plate appearances for ``batting`` (none for a pitcher at bat), batters faced for ``pitching``, chances otherwise |

    Raises:
        ValueError: If ``pbp`` has no final regular-season game in ``schedule`` or more than one
            season, or ``pitches`` come without ``expected_era`` and ``leverage``.

    Example:
        Quick start::

            from sportsdataverse import mlb
            parts = mlb.mlb_player_value_parts(
                mlb.load_mlb_pbp([1995]), mlb.load_mlb_runners([1995]), mlb.load_mlb_schedule([1993, 1994, 1995])
            )

    See Also:
        mlb_player_value: Adds the parts up.
    """
    if pitches is not None and (expected_era is None or leverage is None):
        raise ValueError("pitches need expected_era (load_mlb_xera) and leverage (load_mlb_leverage_index)")
    games = _final_games(schedule)
    plays = _plate_appearances(pbp, runners, games)
    seasons = plays["season"].unique().to_list()
    if len(seasons) != 1:
        raise ValueError(f"pbp must hold final regular-season games of one season in schedule, got {sorted(seasons)}")
    runners = runners.join(plays.select("game_pk").unique(), on="game_pk", how="semi")
    parks = mlb_park_run_factors(schedule)
    assert isinstance(parks, pl.DataFrame)
    values = _event_values(plays)
    chances = _extra_bases(plays, pbp, runners)
    pitcher_games = _pitcher_games(plays, runners, parks, values)
    parts = [
        _batting(plays, values, parks),
        _steals(plays, runners),
        _part(chances, "runner_id", "bat_team_id", "extra_bases"),
    ]
    if pitches is None:
        if fielding_time is not None:
            fielded = fielding_time.join(plays.select("game_pk").unique(), on="game_pk", how="semi")
            parts.append(_position(pl.concat([fielded, _designated_hitters(plays, fielded)], how="vertical_relaxed")))
        parts.append(_part(pitcher_games, "player_id", "team_id", "pitching", runs="allowed", n=pl.col("bf").sum()))
    else:
        assert expected_era is not None and leverage is not None
        parts += _fielding_and_pitching(
            plays,
            runners,
            pitches,
            values=values,
            chances=chances,
            pitcher_games=pitcher_games,
            expected_era=expected_era,
            leverage=leverage,
            min_fit=min_fit,
        )
    out = pl.concat(parts).sort("game_pk", "team_id", "player_id", "part")
    return _out(out, return_as_pandas)


def _replacement(parts: pl.DataFrame, earlier: pl.DataFrame, in_total: Sequence[str]) -> pl.DataFrame:
    """Runs per opportunity of players outside every club's regulars of the last two seasons, five seasons pooled."""
    frames = []
    for role, part, names in (("hitter", "batting", HITTER_PARTS), ("pitcher", "pitching", PITCHER_PARTS)):
        time = (
            pl.concat([earlier.filter(pl.col("part") == part), parts.filter(pl.col("part") == part)])
            .group_by("season", "team_id", "player_id")
            .agg(pl.col("opportunities").sum())
        )
        have = set(time["season"].to_list())
        counted = pl.col("part").is_in([p for p in names if p in in_total])
        runs = parts.filter(counted).group_by("season", "player_id").agg(pl.col("runs").sum())
        volume = time.group_by("season", "player_id").agg(pl.col("opportunities").sum())
        rows = []
        for season in sorted(parts["season"].unique()):
            if not {season - 1, season - 2} <= have:
                continue
            regulars = (
                time.filter(pl.col("season").is_between(season - 2, season - 1))
                .group_by("team_id", "player_id")
                .agg(pl.col("opportunities").sum())
                .sort("team_id", "player_id")  # ties for the last place go by id, not by row order
                .filter(pl.col("opportunities").rank("ordinal", descending=True).over("team_id") <= _REGULARS[role])
            )
            fill_ins = (
                volume.filter((pl.col("season") == season) & (pl.col("opportunities") > 0))
                .join(regulars, on="player_id", how="anti")
                .join(runs, on=["season", "player_id"], how="left")
            )
            rows.append((season, float(fill_ins["runs"].sum()), float(fill_ins["opportunities"].sum())))
        for season, _, _ in rows:
            pooled = [r for r in rows if season - _POOLED_SEASONS < r[0] <= season]
            frames.append((season, part, sum(r[1] for r in pooled) / max(sum(r[2] for r in pooled), 1.0)))
    schema = {"season": pl.Int64, "part": pl.Utf8, "rate": pl.Float64}
    return pl.DataFrame(frames, schema=schema, orient="row")


def _player_seasons(parts: pl.DataFrame, who: list[str], in_total: Sequence[str]) -> pl.DataFrame:
    """One row per ``who``: playing time, each part, their total and half the width of its 80% range."""
    counted = pl.col("part").is_in(in_total)
    wide = parts.group_by(who).agg(
        pl.col("game_pk").n_unique().cast(pl.Int64).alias("games"),
        pl.col("opportunities").filter(pl.col("part") == "batting").sum().alias("plate_appearances"),
        pl.col("opportunities").filter(pl.col("part") == "pitching").sum().alias("batters_faced"),
        *[pl.col("runs").filter(pl.col("part") == p).sum().alias(p) for p in ALL_PARTS],
        pl.col("runs").filter(counted).sum().alias("runs_above_average"),
    )
    spread = (
        parts.group_by(*who, "game_pk")
        .agg(pl.col("runs").filter(counted).sum())
        .group_by(who)
        .agg((pl.col("runs").std() * pl.len().sqrt() * _Z80).alias("half_range"))
    )
    return wide.join(spread, on=who)


def _wins(seasons: pl.DataFrame, rate: pl.DataFrame, per_win: pl.DataFrame) -> pl.DataFrame:
    """Add replacement runs, wins and the range in wins to :func:`_player_seasons`, most wins first."""
    hitters, pitchers = (
        rate.filter(pl.col("part") == p).select("season", pl.col("rate").alias(f"{p}_rate"))
        for p in ("batting", "pitching")
    )
    wins = pl.col("runs_above_replacement") / pl.col("runs_per_win")
    margin = pl.col("half_range") / pl.col("runs_per_win")
    return (
        seasons.join(hitters, on="season", how="left")
        .join(pitchers, on="season", how="left")
        .join(per_win.select("season", "runs_per_win"), on="season", how="left")
        .with_columns(
            (
                -pl.col("plate_appearances") * pl.col("batting_rate")
                - pl.col("batters_faced") * pl.col("pitching_rate")
            ).alias("replacement_runs")
        )
        .with_columns((pl.col("runs_above_average") + pl.col("replacement_runs")).alias("runs_above_replacement"))
        .with_columns(
            wins.alias("wins_above_replacement"),
            (wins - margin).alias("wins_low"),
            (wins + margin).alias("wins_high"),
        )
        .drop("half_range", "batting_rate", "pitching_rate", "runs_per_win")
        .sort(
            "season",
            "wins_above_replacement",
            "runs_above_average",
            "player_id",
            descending=[False, True, True, False],
            nulls_last=True,
        )
    )


def mlb_player_value(
    parts: pl.DataFrame,
    schedule: pl.DataFrame,
    *,
    earlier: Optional[pl.DataFrame] = None,
    parts_in_total: Optional[Sequence[str]] = None,
    by_team: bool = True,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Runs above average, runs and wins above replacement, and an 80% range, by player and season.

    This number has not passed its own pass rule: see the module's notes before ranking anyone by it.

    A replacement player is one outside every club's 13 hitters and 12 pitchers with the most
    playing time over the last two seasons. The range is what a resample of the player's games would
    give; it does not cover the fitted constants or the fielding model.

    Args:
        parts: One or more seasons of :func:`mlb_player_value_parts`, all with ``pitches`` or all without.
        schedule: :func:`load_mlb_schedule` for the same seasons.
        earlier: Parts of the two seasons before the first one, read for playing time alone. A season
            without two seasons before it has null replacement columns until a pooled one covers it.
        parts_in_total: Parts to add up. The default leaves out :data:`PARTS_LEFT_OUT` where there is
            fielding, and adds every part where there is none.
        by_team: One row per club a player had that season; ``False`` gives one row per player.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: one row per season, club and player, most wins first. Without fielding the
        totals and the range end in ``_no_fielding``, and the fielding columns are 0.

        | Column | Type | Description |
        |---|---|---|
        | season | Int64 | Season |
        | team_id | Int64 | MLB club id (only with ``by_team``) |
        | player_id | Int64 | MLB player id |
        | games | Int64 | Games with any part |
        | plate_appearances | Float64 | Plate appearances, none for a pitcher at bat |
        | batters_faced | Float64 | Batters faced |
        | batting | Float64 | Batting runs, park adjusted |
        | steals | Float64 | Steal runs |
        | extra_bases | Float64 | Runs from bases taken on hits and outs |
        | range | Float64 | Range runs, from outs above average |
        | double_plays | Float64 | Double-play runs |
        | arm | Float64 | Outfield arm runs |
        | framing | Float64 | Framing runs |
        | throwing | Float64 | Catcher throwing runs |
        | blocking | Float64 | Catcher blocking runs |
        | position | Float64 | Runs for the positions played |
        | pitching | Float64 | Runs prevented |
        | leverage | Float64 | Runs for the leverage a reliever entered in |
        | runs_above_average | Float64 | Sum of the parts in the total |
        | replacement_runs | Float64 | Runs a replacement would have cost in the same playing time |
        | runs_above_replacement | Float64 | The two together |
        | wins_above_replacement | Float64 | Those runs over the season's runs per win |
        | wins_low | Float64 | Low end of the 80% range, null with one game |
        | wins_high | Float64 | High end of the 80% range, null with one game |

    Raises:
        ValueError: If seasons with and without fielding are mixed, or a part name is unknown.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse import mlb
            schedule = mlb.load_mlb_schedule([1993, 1994, 1995])
            seasons = [
                mlb.mlb_player_value_parts(mlb.load_mlb_pbp([y]), mlb.load_mlb_runners([y]), schedule)
                for y in (1993, 1994, 1995)
            ]
            # Replacement level is measured on the three seasons together.
            value = mlb.mlb_player_value(seasons[2], schedule, earlier=pl.concat(seasons[:2]))

    See Also:
        mlb_player_value_parts: The parts this adds up.
        mlb_runs_per_win: The runs each win costs.
    """
    fielding_seasons = set(parts.filter(pl.col("part") == "range")["season"].to_list())
    if fielding_seasons and fielding_seasons != set(parts["season"].to_list()):
        raise ValueError("seasons with and without fielding give different numbers: value them separately")
    in_total = tuple(parts_in_total if parts_in_total is not None else _TOTAL if fielding_seasons else _NO_FIELDING)
    if unknown := set(in_total) - set(ALL_PARTS):
        raise ValueError(f"unknown parts {sorted(unknown)}; choose from {list(ALL_PARTS)}")
    who = ["season", "team_id", "player_id"] if by_team else ["season", "player_id"]
    rate = _replacement(parts, parts.clear() if earlier is None else earlier, in_total)
    per_win = mlb_runs_per_win(schedule)
    assert isinstance(per_win, pl.DataFrame)
    out = _wins(_player_seasons(parts, who, in_total), rate, per_win)
    if not fielding_seasons:
        renamed = ("runs_above_average", "runs_above_replacement", "wins_above_replacement", "wins_low", "wins_high")
        out = out.rename({c: f"{c}_no_fielding" for c in renamed})
    return _out(out, return_as_pandas)
