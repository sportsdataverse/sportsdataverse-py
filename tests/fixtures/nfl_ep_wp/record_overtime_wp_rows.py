"""Capture live nflverse overtime rows for the overtime WP parity test (tests/nfl/test_nfl_ot_wp.py).

Writes ``overtime_wp_rows.parquet``: every overtime row (``qtr > 4``) of the first regular-season and
the first postseason overtime game (by sorted ``game_id``) of each season in ``SEASONS``, plus the
``EXTRA_GAMES`` (answering two-point tries and the rare overtime throws), from the nflverse
``play_by_play_{season}`` releases. The seasons span every rule key of nflfastR's overtime model:
sudden death (2010 regular season), modified sudden death with a 15-minute (2011-2016) and a 10-minute
(2017-2024) regular-season period and in the postseason, and both-possess (postseason from 2022,
regular season from 2025), across the kickoff-spot regimes. ``wp`` / ``vegas_wp`` / ``wpa`` /
``air_wpa`` / ``yac_wpa`` are nflverse's own values, produced by nflfastR's overtime model
(nflverse/nflfastR #644). ``receive_2h_ko`` is derived on the full game, as
``ep_wp._derive_air_yac_wpa`` does. Overtime rows alone are enough: the possession number and the
overtime values read only overtime rows.
This is a capture, not a regenerator: a rerun after nflverse republishes may pick up changed values,
and the committed parquet is the fixture.

Usage (from the sdv-py root): ``uv run python tests/fixtures/nfl_ep_wp/record_overtime_wp_rows.py``
"""

from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = (2010, 2011, 2014, 2015, 2017, 2019, 2020, 2021, 2022, 2023, 2024, 2025)
# the 2025 both-possess overtimes with an answering two-point try, every 2019-2025 overtime 4th-down throw short
# of the line to gain (a turnover on downs; trailing on the second possession loses), a throw at the gun of a
# regular-season overtime, an end-zone throw in the postseason, and a game whose drive and fixed_drive differ
# on a valued overtime row (nflfastR's possession number reads drive)
EXTRA_GAMES = (
    "2025_09_JAX_LV", "2025_13_DEN_WAS", "2025_16_LA_SEA", "2020_05_LAC_NO", "2021_18_PIT_BAL", "2022_09_TEN_KC",
    "2024_18_JAX_IND", "2022_01_IND_HOU", "2019_18_MIN_NO", "2015_06_DEN_CLE",
)  # fmt: skip
KEEP = (
    "game_id", "play_id", "season", "season_type", "week", "qtr", "drive", "fixed_drive", "posteam", "defteam",
    "home_team", "away_team", "roof", "spread_line", "desc", "play_type", "kickoff_attempt", "extra_point_attempt",
    "extra_point_result", "two_point_attempt", "two_point_conv_result", "yardline_100", "down", "ydstogo",
    "half_seconds_remaining", "game_seconds_remaining", "score_differential", "posteam_timeouts_remaining",
    "defteam_timeouts_remaining", "receive_2h_ko", "air_yards", "yards_after_catch", "complete_pass", "penalty",
    "wp", "vegas_wp", "wpa", "air_wpa", "yac_wpa",
)  # fmt: skip


def season_rows(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).sort("game_id", "play_id")
    pbp = pbp.with_columns(
        pl.when((pl.col("qtr") <= 2) & (pl.col("posteam") == pl.col("defteam").drop_nulls().first().over("game_id")))
        .then(1.0)
        .otherwise(0.0)
        .alias("receive_2h_ko")
    )
    ot_games = pbp.filter(pl.col("qtr") > 4).select("game_id", "season_type").unique().sort("game_id")
    games = ot_games.group_by("season_type").agg(pl.col("game_id").first())["game_id"].to_list()
    games += [g for g in EXTRA_GAMES if g.startswith(f"{season}_") and g not in games]
    rows = pbp.filter(pl.col("game_id").is_in(games) & (pl.col("qtr") > 4))
    return rows.select([c for c in KEEP if c in rows.columns])


def main() -> None:
    out = Path(__file__).parent / "overtime_wp_rows.parquet"
    frames = [season_rows(s) for s in SEASONS]
    rows = pl.concat(frames, how="diagonal_relaxed").sort("game_id", "play_id")
    rows.write_parquet(out)
    print(rows.group_by("season", "season_type").agg(pl.col("game_id").n_unique(), pl.len()).sort("season"))


if __name__ == "__main__":
    main()
