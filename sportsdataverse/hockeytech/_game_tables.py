"""Shot values and team and goalie games for the AHL, OHL, QMJHL and ECHL, behind the league families' functions.

The feeds of these four leagues have every shot on goal with its place, goalie and shooter, and no shift chart and no
missed or blocked shots. :mod:`._strength` works out who was short, :mod:`._shot_model` values the shots, and the same
functions that build the NHL and PWHL tables do the rest.
"""

from __future__ import annotations

import re
from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.hockeytech._leagues import LEAGUES
from sportsdataverse.hockeytech._shot_model import with_xg
from sportsdataverse.hockeytech._strength import game_strength, with_clock
from sportsdataverse.nhl.nhl_arena import nhl_arena_adjusted_shots
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value, nhl_shot_value_summary
from sportsdataverse.nhl.nhl_team_goalie_games import nhl_goalie_games, nhl_team_games
from sportsdataverse.pwhl._impact_contract import IMPACT_PBP_CONTRACT, _assert_rink_feet, _require, hockeytech_contract

_REGULATION = 3600
#: What a ``{league}_pbp`` frame must have for the tables.
_NEEDS = (
    "game_id",
    "event",
    "event_type",
    "team_id",
    "period_of_game",
    "time_of_period",
    "x_coord",
    "y_coord",
    "x_coord_fixed",
    "y_coord_fixed",
    "player_id",
    "goal",
    "goalie_id",
    "goalie_out_id",
    "game_date",
    "game_season",
    "home_team",
    "home_team_id",
    "away_team",
    "away_team_id",
)
#: Columns a feed answer without a goal, or without a penalty or an assist, does not have.
_AT_TIMES = {"empty_net": pl.Utf8(), "player_two_id": pl.Int64()}
#: Per-game facts the closing row repeats.
_OF_THE_GAME = ("game_id", "season", "home_abbr", "away_abbr")


def _with_ends(plays: pl.DataFrame, shootouts: pl.DataFrame, overtime_seconds: int) -> pl.DataFrame:
    """The contract plays with a closing row per game, since the feed's last play can come minutes before the end.

    A game ends at 60:00 when regulation decided it, at the overtime goal, or when the overtime runs out.
    """
    goal = pl.col("event_type") == "GOAL"
    ends = (
        plays.group_by("game_id", maintain_order=True)
        .agg(
            *(pl.col(c).first() for c in _OF_THE_GAME[1:]),
            pl.col("game_seconds").max().alias("_last"),
            (goal & (pl.col("event_team_abbr") == pl.col("home_abbr"))).sum().alias("_home"),
            (goal & (pl.col("event_team_abbr") == pl.col("away_abbr"))).sum().alias("_away"),
        )
        .join(shootouts.with_columns(_shootout=True), on="game_id", how="left", maintain_order="left")
        .with_columns(_level=(pl.col("_home") == pl.col("_away")) | pl.col("_shootout").fill_null(False))
        .with_columns(
            game_seconds=pl.when("_level")
            .then(pl.max_horizontal("_last", pl.lit(_REGULATION + overtime_seconds)))
            .otherwise(pl.max_horizontal("_last", pl.lit(_REGULATION)))
        )
        .with_columns(period=pl.max_horizontal(pl.lit(3), (pl.col("game_seconds") - 1) // 1200 + 1))
        .with_columns(
            period_type=pl.when(pl.col("period") <= 3).then(pl.lit("REGULAR")).otherwise(pl.lit("OVERTIME")),
            event_type=pl.lit("GAME_END"),
            empty_net=False,
        )
        .select(
            pl.col(c).cast(t) if c in (*_OF_THE_GAME, *_CLOSING) else pl.lit(None, dtype=t).alias(c)
            for c, t in IMPACT_PBP_CONTRACT.items()
        )
    )
    return (
        pl.concat([plays, ends])
        .with_row_index("_order")
        .with_columns(_first=pl.col("_order").min().over("game_id"))
        .sort("_first", "_order")
        .drop("_first", "_order")
        .with_columns(
            event_idx=pl.int_range(pl.len(), dtype=pl.Int64),
            event_id=pl.int_range(pl.len(), dtype=pl.Int64).over("game_id"),
        )
    )


#: Columns of the NHL tables these feeds have nothing for. A miss, a block, a stoppage, a takeaway or a giveaway is
#: never recorded, and the goalie's freeze and the puck's next zone are not either.
_UNSEEN = frozenset(
    ("shot_attempts", "unblocked_attempts", "unblocked_share", "is_unblocked", "is_on_goal", "outcome")
    + ("shots_frozen", "shots_play_stopped", "shots_continued_in_zone", "shots_continued_out_of_zone")
    + ("takeaways", "giveaways", "defensive_zone_giveaways", "blocks", "attempt_weight", "unblocked_weight")
)
#: Events only some of the feeds have.
_ONLY_IN = {"hits": ("qmjhl",), "faceoffs_won": ("ohl", "qmjhl")}
#: Created xG needs the chance of a rebound, which has no model here. The score and venue weights are the NHL's: AHL and
#: ECHL teams that trail outshoot the leader as NHL teams do, but in 2025-26 OHL and QMJHL teams did not.
_MADE = re.compile("created_xg$|score_venue_adjusted")
_CLOSING = ("game_seconds", "period", "period_type", "event_type", "empty_net")


#: Seconds between two shots of one team after which a whistle in between is likelier than not, when the first did not
#: score. In 2024-26 a faceoff came between 48% of the pairs 25 to 30 seconds apart and 52% of those 30 to 35 apart, in
#: the OHL and the QMJHL alike.
_ALIVE = 30


def _with_whistles(plays: pl.DataFrame) -> pl.DataFrame:
    """The plays of a feed that has no faceoffs, with a stoppage ``_ALIVE`` seconds after a play nothing follows by then.

    A flurry ends at a whistle. Without any, the AHL's and ECHL's ran on for minutes, up to fifteen.
    """
    at = ["game_id", "period"]
    seen = plays.filter(pl.col("event_type") != "GOALIE_CHANGE")
    quiet = seen.with_columns(_next=pl.col("game_seconds").shift(-1).over(at), _order=2 * pl.col("event_idx")).filter(
        pl.col("_next") - pl.col("game_seconds") > _ALIVE
    )
    kept = (*_OF_THE_GAME, "period", "period_type", "event_idx", "event_id")
    stops = quiet.select(
        *(pl.col(c) if c in kept else pl.lit(None, dtype=t).alias(c) for c, t in plays.schema.items()),
        pl.col("_order") + 1,
    ).with_columns(
        game_seconds=(quiet["game_seconds"] + _ALIVE).cast(plays.schema["game_seconds"]),
        event_type=pl.lit("STOP"),
        empty_net=pl.lit(False),
    )
    return pl.concat([plays.with_columns(_order=2 * pl.col("event_idx")), stops]).sort("_order").drop("_order")


def _inputs(pbp: pl.DataFrame, league: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """The contract plays, the stand-in line changes and the shot values of ``{league}_pbp`` frames."""
    if not isinstance(pbp, pl.DataFrame):
        pbp = pl.from_pandas(pbp)
    _require(pbp, _NEEDS, f"{league}_pbp")
    pbp = pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in _AT_TIMES.items() if c not in pbp.columns)
    _assert_rink_feet(pbp)
    overtime = LEAGUES[league].ot_period_length
    plays, chart = game_strength(with_clock(pbp.drop("_row", strict=False)), overtime)
    plays = with_xg(plays, league).with_columns(
        pl.format("{}v{}", "skaters_home", "skaters_away").alias("strength_state"),
        pl.lit(True).alias("strength_state_valid"),
        *([] if "home_win" in plays.columns else [pl.lit(None, dtype=pl.Utf8).alias("home_win")]),
    )
    shootouts = pbp.filter(pl.col("event") == "shootout").select(pl.col("game_id").cast(pl.Int64)).unique()
    contract = _with_ends(hockeytech_contract(plays, f"{league}_pbp"), shootouts, overtime)
    shots = nhl_shot_value(contract, xg_scored=True)
    if league not in _ONLY_IN["faceoffs_won"]:  # the made-up whistles may end a flurry and tell nothing else
        whistled = nhl_shot_value(_with_whistles(contract), xg_scored=True)
        shots = shots.with_columns(whistled.select(c for c in shots.columns if c.startswith("flurry_")))
    return contract, chart, shots


def _seen(columns: list[str], league: str) -> list[str]:
    """The columns this league's feed has something to say about, a shot attempt being a shot on goal in all four."""
    only = {event for event, leagues in _ONLY_IN.items() if league not in leagues}

    def about(column: str) -> str:
        return column.removeprefix("for_").removeprefix("against_")

    return [
        c for c in columns if about(c) not in _UNSEEN | only and not about(c).startswith("x_") and not _MADE.search(c)
    ]


def league_shot_value(pbp: pl.DataFrame, league: str, return_as_pandas: bool = False) -> Any:
    """:func:`~sportsdataverse.nhl.nhl_shot_value` rows, and the spots of the shots, for one of the four leagues."""
    plays, _, shots = _inputs(pbp, league)
    way = pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1.0).otherwise(-1.0)
    spots = plays.select("game_id", "event_id", x=pl.col("x_fixed") * way, y=pl.col("y_fixed") * way)
    shots = shots.join(spots, on=["game_id", "event_id"], how="left", maintain_order="left").with_columns(
        distance=((89 - pl.col("x")) ** 2 + pl.col("y") ** 2).sqrt()
    )
    shots = shots.select(_seen(shots.columns, league))
    return _as_pandas(shots) if return_as_pandas else shots


def league_arena_adjusted_shots(pbp: pl.DataFrame, league: str, return_as_pandas: bool = False) -> Any:
    """:func:`~sportsdataverse.nhl.nhl_arena_adjusted_shots` for the plays of one of the four leagues."""
    return nhl_arena_adjusted_shots(_inputs(pbp, league)[0], return_as_pandas=return_as_pandas)


def league_shooter_games(pbp: pl.DataFrame, league: str, return_as_pandas: bool = False) -> Any:
    """What each shooter did in each game, from :func:`league_shot_value`."""
    shots = _inputs(pbp, league)[2]
    by = ["season", "game_id", "shooter_id", "team_abbr", "opponent_abbr", "is_home"]
    out = nhl_shot_value_summary(shots, by).sort("game_id", "is_home", "shooter_id")
    out = out.filter(pl.col("shooter_id").is_not_null()).rename({"shooter_id": "player_id"})
    out = out.select(_seen(out.columns, league))
    return _as_pandas(out) if return_as_pandas else out


def league_team_games(pbp: pl.DataFrame, league: str, return_as_pandas: bool = False) -> Any:
    """:func:`~sportsdataverse.nhl.nhl_team_games` for the plays of one of the four leagues."""
    plays, chart, shots = _inputs(pbp, league)
    out = nhl_team_games(plays, shots, shifts=chart).rename({"attempt_share": "shots_on_goal_share"})
    out = out.select(_seen(out.columns, league))
    return _as_pandas(out) if return_as_pandas else out


def league_goalie_games(pbp: pl.DataFrame, league: str, return_as_pandas: bool = False) -> Any:
    """:func:`~sportsdataverse.nhl.nhl_goalie_games` for the plays of one of the four leagues."""
    plays, chart, shots = _inputs(pbp, league)
    out = nhl_goalie_games(plays, shots, shifts=chart)
    out = out.select(_seen(out.columns, league))
    return _as_pandas(out) if return_as_pandas else out
