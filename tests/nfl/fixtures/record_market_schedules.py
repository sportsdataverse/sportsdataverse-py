"""Record the nfl_predict_games schedule fixtures: real 2024 slices of both package schedules and the ratings.

Run from the repo root (network): ``python tests/nfl/fixtures/record_market_schedules.py``. Writes
``market_schedules/{nflverse,espn}_schedule_2024.parquet`` (week 1, plus ESPN's Pro Bowl, so the LAR/WSH
abbreviations and an unrated team are present) and ``market_schedules/ratings_2024.parquet``.
"""

from pathlib import Path

import polars as pl

import sportsdataverse.nfl as nfl

OUT = Path(__file__).resolve().parent / "market_schedules"
OUT.mkdir(exist_ok=True)
nfl.load_nfl_schedule([2024]).filter(pl.col("week") == 1).select(
    "game_id", "season", "week", "home_team", "away_team", "location"
).write_parquet(OUT / "nflverse_schedule_2024.parquet")
espn = nfl.espn_nfl_schedule(dates=2024)
espn.filter(
    ((pl.col("season_type") == 2) & (pl.col("week") == 1)) | pl.col("home_abbreviation").is_in(["AFC", "NFC"])
).select(
    "game_id", "season_type", "week", "home_id", "away_id", "home_abbreviation", "away_abbreviation", "neutral_site"
).write_parquet(OUT / "espn_schedule_2024.parquet")
nfl.nfl_ratings(2024).select("team_id", "adj_off_epa", "adj_def_epa", "adj_net").write_parquet(
    OUT / "ratings_2024.parquet"
)
