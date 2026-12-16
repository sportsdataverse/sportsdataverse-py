"""Capture live nflverse overtime rows for the overtime two-point test (tests/nfl/test_nfl_fourth_down.py).

Writes ``overtime_tries.parquet``: every overtime row (``qtr > 4``) of every 2019-2025 game with an overtime try
(an extra point or a two-point attempt), from the nflverse ``play_by_play_{season}`` releases. A try follows an
overtime touchdown only when the touchdown does not end the game: under the both-possess rule (postseason from
2022, regular season from 2025). ``wp`` / ``vegas_wp`` on a try row are nflverse's own, from nflfastR's overtime
model (nflverse/nflfastR #644), which values the try as the make probability times the value after the made try
plus the miss times the value after the missed one; the test checks ``get_2pt_probs``'s overtime outcome values
against them. This is a capture, not a regenerator: a rerun after nflverse republishes may pick up changed values,
and the committed parquet is the fixture.

Usage (from the sdv-py root): ``uv run python tests/nfl/fixtures/record_overtime_tries.py``
"""

from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = range(2019, 2026)
KEEP = (
    "game_id", "play_id", "season", "season_type", "week", "qtr", "drive", "fixed_drive", "posteam", "defteam",
    "home_team", "away_team", "roof", "spread_line", "total_line", "home_opening_kickoff", "desc", "play_type",
    "kickoff_attempt", "extra_point_attempt", "two_point_attempt", "extra_point_result", "two_point_conv_result",
    "touchdown", "td_team", "yardline_100", "down", "ydstogo", "quarter_seconds_remaining",
    "half_seconds_remaining", "game_seconds_remaining", "score_differential", "posteam_timeouts_remaining",
    "defteam_timeouts_remaining", "home_timeouts_remaining", "away_timeouts_remaining", "wp", "vegas_wp",
)  # fmt: skip


def season_rows(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).sort("game_id", "play_id")
    ot = pbp.filter(pl.col("qtr") > 4)
    games = (
        ot.filter((pl.col("extra_point_attempt") == 1) | (pl.col("two_point_attempt") == 1))
        .get_column("game_id")
        .unique()
    )
    rows = ot.filter(pl.col("game_id").is_in(games.implode()))
    return rows.select([c for c in KEEP if c in rows.columns])


def main() -> None:
    out = Path(__file__).parent / "overtime_tries.parquet"
    rows = pl.concat([season_rows(s) for s in SEASONS], how="diagonal_relaxed").sort("game_id", "play_id")
    rows.write_parquet(out)
    print(
        rows.group_by("season")
        .agg(
            pl.col("game_id").n_unique().alias("games"),
            pl.len().alias("rows"),
            ((pl.col("extra_point_attempt") == 1) | (pl.col("two_point_attempt") == 1)).sum().alias("tries"),
        )
        .sort("season")
    )


if __name__ == "__main__":
    main()
