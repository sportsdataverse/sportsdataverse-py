"""Replay the frozen Elo defaults across two completed MBB seasons."""

from dataclasses import FrozenInstanceError
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.wexp.elo import EloConfig, elo_ratings

FIXDIR = Path(__file__).resolve().parents[1] / "fixtures" / "bb_college_season"


def test_mbb_elo_defaults_keep_each_walk_independent() -> None:
    cfg = EloConfig()
    with pytest.raises(FrozenInstanceError):
        cfg.hfa = 0.0

    seasons = [
        pl.read_parquet(FIXDIR / f"mbb_schedule_{year}.parquet")
        .filter("completed")
        .select(
            "game_id",
            "season",
            "neutral_site",
            home_team=pl.col("home_team_id"),
            away_team=pl.col("away_team_id"),
            week=pl.col("date").rank("dense"),
            home_margin=pl.col("home_score") - pl.col("away_score"),
        )
        for year in (2024, 2025)
    ]
    games = pl.concat(seasons)
    rated = elo_ratings(games)
    full = elo_ratings(games, EloConfig(carryover=1.0))
    assert elo_ratings(pl.concat(seasons[::-1])).sort("game_id").equals(rated.sort("game_id"))
    assert rated.equals(elo_ratings(games, cfg))

    neutral = rated.filter("neutral_site")
    assert neutral.height == 1493
    diff = neutral["home_elo_pre"] - neutral["away_elo_pre"]
    assert neutral["p_home"].to_list() == pytest.approx((1 / (10 ** (-diff / cfg.z) + 1)).to_list())

    # Check the first game after the season boundary against unreverted ratings.
    opener = rated.filter(pl.col("season") == 2025).sort("week", maintain_order=True).row(0, named=True)
    previous = full.filter(pl.col("game_id") == opener["game_id"]).row(0, named=True)
    for column in ("home_elo_pre", "away_elo_pre"):
        assert previous[column] != cfg.init
        assert opener[column] == pytest.approx(cfg.init + cfg.carryover * (previous[column] - cfg.init))
