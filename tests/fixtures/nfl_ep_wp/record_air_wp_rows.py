"""Capture real nflverse pass rows for the air-WP parity test (tests/nfl/test_ep_wp_air_yac.py).

Writes ``air_wp_rows.parquet``: regulation pass attempts with ``air_yards`` from the nflverse
``play_by_play_{season}`` releases of 2010, 2013, 2019, 2024 and 2025 (one season per conversion and
kickoff-start regime), sorted by ``game_id, play_id``. For each season, every row of the three edge cases
(capped at 25 each: a 4th-down throw short of the line to gain, a throw reaching the end zone, a throw with
under 10 s left in the half) plus every 150th other row. ``receive_2h_ko`` is derived on the FULL game, as
``ep_wp._derive_air_yac_wpa`` does, and stored so the sampled rows score as they do in production.
``record_air_wp_oracle.R`` then adds nflfastR master's air WPA on the same rows.

Usage (from the sdv-py root): ``uv run python tests/fixtures/nfl_ep_wp/record_air_wp_rows.py``
"""

from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = (2010, 2013, 2019, 2024, 2025)
KEEP = (
    "game_id", "play_id", "season", "season_type", "qtr", "posteam", "defteam", "home_team", "away_team", "play_type",
    "air_yards", "yardline_100", "ydstogo", "down", "half_seconds_remaining", "game_seconds_remaining",
    "score_differential", "posteam_timeouts_remaining", "defteam_timeouts_remaining", "receive_2h_ko",
    "wp", "wpa", "two_point_attempt", "penalty", "yards_after_catch", "complete_pass",
)  # fmt: skip


def season_rows(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).sort("game_id", "play_id")
    pbp = pbp.with_columns(
        pl.when((pl.col("qtr") <= 2) & (pl.col("posteam") == pl.col("defteam").drop_nulls().first().over("game_id")))
        .then(1.0)
        .otherwise(0.0)
        .alias("receive_2h_ko")
    )
    passes = pbp.filter(
        (pl.col("play_type") == "pass") & pl.col("air_yards").is_not_null() & (pl.col("qtr") <= 4)
    ).with_row_index("_i")
    edges = [
        (pl.col("down") == 4) & (pl.col("air_yards") < pl.col("ydstogo")),
        pl.col("yardline_100") - pl.col("air_yards") <= 0,
        pl.col("half_seconds_remaining") < 10,
    ]
    picked = [passes.filter(e.fill_null(False)).head(25) for e in edges]
    picked.append(passes.filter(pl.col("_i") % 150 == 0))
    return pl.concat(picked).unique("_i").sort("game_id", "play_id").select(KEEP)


def main() -> None:
    out = pl.concat([season_rows(s) for s in SEASONS], how="vertical_relaxed")
    out = out.with_columns(
        pl.col(c).cast(pl.Float64) for c in out.columns if out.schema[c].is_numeric() and c != "season"
    )
    path = Path(__file__).with_name("air_wp_rows.parquet")
    out.write_parquet(path)
    print(path, out.height, "rows")


if __name__ == "__main__":
    main()
