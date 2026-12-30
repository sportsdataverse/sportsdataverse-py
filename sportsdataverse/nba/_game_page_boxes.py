"""Box-score inputs and rate schemas for live and final basketball game pages."""

from __future__ import annotations

import importlib
from collections.abc import Callable

import polars as pl

_TEAM_RATES_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "team_id": pl.Int32,
    "efg_pct": pl.Float64,
    "tov_pct": pl.Float64,
    "orb_pct": pl.Float64,
    "ft_rate": pl.Float64,
    "possessions": pl.Float64,
    "off_rtg": pl.Float64,
    "def_rtg": pl.Float64,
    "pace": pl.Float64,
    "total_turnovers": pl.Int32,
    "game_minutes": pl.Int64,
}
_PLAYER_RATES_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "athlete_id": pl.Int32,
    "team_id": pl.Int32,
    "ts_pct": pl.Float64,
    "usg_pct": pl.Float64,
}


def _check_two_teams(team_box: pl.DataFrame, who: str) -> None:
    if team_box.height != 2:
        raise ValueError(f"{who} needs the two team rows of one game, got {team_box.height} team rows")
    if (
        team_box["game_id"].null_count()
        or team_box["team_id"].null_count()
        or team_box["game_id"].n_unique() != 1
        or team_box["team_id"].n_unique() != 2
    ):
        raise ValueError(f"{who} needs two different teams of the same game_id")


def _pair_team_boxes(team_box: pl.DataFrame, poss: pl.Expr) -> pl.DataFrame:
    """Attach opponent points, defensive rebounds and the opposing estimate of possessions."""
    own = team_box.with_columns(poss.cast(pl.Float64).alias("_own_poss"))
    opp = own.select(
        pl.col("game_id"),
        pl.col("team_id").alias("_opp_id"),
        pl.col("team_score").alias("_opp_score"),
        pl.col("defensive_rebounds").alias("_opp_drb"),
        pl.col("_own_poss").alias("_opp_poss"),
    )
    return own.join(opp, on="game_id", how="inner").filter(pl.col("team_id") != pl.col("_opp_id"))


def _converter(lg: str, kind: str) -> Callable[..., pl.DataFrame]:
    """``helper_<lg>_<kind>`` from ``sportsdataverse.<lg>.<lg>_<kind>`` (play_by_play / team_box / player_box)."""
    module = importlib.import_module(f"sportsdataverse.{lg}.{lg}_{kind}")
    convert: Callable[..., pl.DataFrame] = getattr(module, f"helper_{lg}_{kind}")
    return convert


def _game_boxes(final: dict, lg: str, comp: dict) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """``(team_box, player_box, rate_team_box, rate_player_box)``; a live game's partial boxes get null rate inputs."""
    live = ((comp.get("status") or {}).get("type") or {}).get("state") == "in"
    if live:
        # The shared WBB converter accepts incomplete ESPN team boxes for all four leagues.
        team_box = _converter("wbb", "team_box")(final, allow_partial=True)
        player_box = _converter(lg, "player_box")(final, allow_partial=True)
    else:
        team_box = _converter(lg, "team_box")(final)
        player_box = _converter(lg, "player_box")(final)
    rate_team_box, rate_player_box = team_box, player_box
    if live:
        # Missing rate inputs propagate as nulls. Keep the original box columns
        # intact and let the normal two-team requirement suppress one-sided rates.
        team_inputs = (
            "field_goals_made",
            "field_goals_attempted",
            "three_point_field_goals_made",
            "free_throws_attempted",
            "offensive_rebounds",
            "defensive_rebounds",
            "total_turnovers" if lg in {"nba", "wnba"} else "turnovers",
        )
        player_inputs = ("field_goals_attempted", "free_throws_attempted", "turnovers", "points")
        if team_box.height == 2:
            rate_team_box = team_box.with_columns(
                pl.lit(None, dtype=pl.Int32).alias(col) for col in team_inputs if col not in team_box.columns
            )
        if player_box.height:
            rate_player_box = player_box.with_columns(
                [pl.lit(None, dtype=pl.Int32).alias(col) for col in player_inputs if col not in player_box.columns]
                + ([pl.lit(None, dtype=pl.Float64).alias("minutes")] if "minutes" not in player_box.columns else [])
            )
    return team_box, player_box, rate_team_box, rate_player_box
