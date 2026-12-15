"""Capture live nflverse overtime rows for the overtime fourth-down test (tests/nfl/test_nfl_fourth_down.py).

Writes ``overtime_fourth_downs.parquet``: every overtime row (``qtr > 4``) of every 2019-2025 game with an
overtime fourth-down decision (a run, pass, punt or field goal on 4th down), from the nflverse
``play_by_play_{season}`` releases. Overtime rows alone are enough: the possession number reads only overtime
rows. ``wp`` / ``vegas_wp`` are nflverse's own values, produced by nflfastR's overtime model
(nflverse/nflfastR #644), which ``sportsdataverse.nfl._ot_wp`` matches to 1e-6; the test checks that the
decision surface values each realized branch at the next snap's state the way that model does.
This is a capture, not a regenerator: a rerun after nflverse republishes may pick up changed values, and the
committed parquet is the fixture.

Usage (from the sdv-py root): ``uv run python tests/nfl/fixtures/record_overtime_fourth_downs.py``
"""

from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = range(2019, 2026)
KEEP = (
    "game_id", "play_id", "season", "season_type", "week", "qtr", "drive", "fixed_drive", "posteam", "defteam",
    "home_team", "away_team", "roof", "spread_line", "total_line", "home_opening_kickoff", "desc", "play_type",
    "kickoff_attempt", "extra_point_result", "two_point_conv_result", "field_goal_result", "punt_attempt",
    "touchdown", "td_team", "first_down", "yards_gained", "fourth_down_converted", "fourth_down_failed",
    "interception", "fumble_lost", "penalty", "yardline_100", "down", "ydstogo", "quarter_seconds_remaining",
    "half_seconds_remaining", "game_seconds_remaining", "score_differential", "posteam_timeouts_remaining",
    "defteam_timeouts_remaining", "wp", "vegas_wp",
)  # fmt: skip


def season_rows(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).sort("game_id", "play_id")
    ot = pbp.filter(pl.col("qtr") > 4)
    games = (
        ot.filter((pl.col("down") == 4) & pl.col("play_type").is_in(["run", "pass", "punt", "field_goal"]))
        .get_column("game_id")
        .unique()
    )
    rows = ot.filter(pl.col("game_id").is_in(games.implode()))
    return rows.select([c for c in KEEP if c in rows.columns])


def main() -> None:
    out = Path(__file__).parent / "overtime_fourth_downs.parquet"
    rows = pl.concat([season_rows(s) for s in SEASONS], how="diagonal_relaxed").sort("game_id", "play_id")
    rows.write_parquet(out)
    print(
        rows.group_by("season").agg(pl.col("game_id").n_unique().alias("games"), pl.len().alias("rows")).sort("season")
    )


if __name__ == "__main__":
    main()
