"""Capture tests/fixtures/nhl_prediction/pbp_shootout_rows_2011_2014.parquet from the released nhl_pbp_full.

Every SHOOTOUT row of the first home shootout win and the first away shootout win per season (2011-2014), among
the games whose shootout rows stop being tied: the pbp of those seasons adds the winner's shootout goal to
``home_score``/``away_score``, sometimes before the shootout is decided. ``test_nhl_in_game_wp.py`` scores them;
fastRhockey's parity fixture carries the same games (its port follows this change).

    uv run python tools/models/nhl_prediction/build_shootout_fixture.py
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.nhl import load_nhl_pbp_full

OUT = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "fixtures"
    / "nhl_prediction"
    / "pbp_shootout_rows_2011_2014.parquet"
)
COLUMNS = [
    "game_id", "season", "event_idx", "event_type", "period", "period_type", "game_seconds_remaining",
    "home_score", "away_score", "home_skaters", "away_skaters", "home_goalie_in", "away_goalie_in",
]  # fmt: skip


def main() -> None:
    frames = []
    for season in (2011, 2012, 2013, 2014):
        so = load_nhl_pbp_full([season]).filter(pl.col("period_type") == "SHOOTOUT")
        untied = (
            so.group_by("game_id")
            .agg(
                (pl.col("home_score") != pl.col("away_score")).any().alias("untied"),
                (pl.col("home_score") - pl.col("away_score")).last().sign().alias("winner"),
            )
            .filter(pl.col("untied"))
            .sort("game_id")
        )
        picks = [g for w in (1, -1) for g in untied.filter(pl.col("winner") == w)["game_id"].head(1).to_list()]
        frames.append(so.filter(pl.col("game_id").is_in(picks)).select(COLUMNS))
    out = pl.concat(frames).sort("game_id", "event_idx")
    out.write_parquet(OUT)
    print(
        f"{OUT.name}: {out.height} rows, games {out['game_id'].unique().sort().to_list()}, "
        f"untied rows {out.filter(pl.col('home_score') != pl.col('away_score')).height}"
    )


if __name__ == "__main__":
    main()
