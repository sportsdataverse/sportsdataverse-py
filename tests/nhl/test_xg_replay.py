"""NHL historical replay evidence and failure modes on real release data."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl.nhl_xg import nhl_xg
from tools.models.nhl_prediction.check_xg import calibration

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests/fixtures/nhl_player_impact"


def test_release_evidence():
    rows = pl.read_csv(ROOT / "tools/models/nhl_prediction/xg_replay.csv")
    assert rows["version"].unique().to_list() == ["2026-11-13"]
    assert rows["sha256"].n_unique() == 17
    assert rows["mae"].to_list() == [0.0] * 34
    assert rows["paired"].equals(rows["shots"])
    for variant, count, ratio in (("5v5", 1431744, 1.00219615), ("st", 405228, 0.996862243)):
        group = rows.filter(pl.col("variant") == variant)
        assert group["year"].to_list() == list(range(2010, 2027))
        assert group["misses"].min() > 0
        assert group["shots"].sum() == count
        assert group["goals"].sum() / group["expected"].sum() == pytest.approx(ratio)


def test_replay_rejects_mislabeled_seasons_and_score_drift():
    pbp = pl.read_parquet(FIX / "pbp_sample.parquet")
    scored = nhl_xg(pbp, model_dir=FIX / "xg_models").with_columns(pl.col("xg").alias("release_xg"))
    assert calibration(scored, 2025).height == 2
    with pytest.raises(ValueError, match="Wrong season"):
        calibration(scored, 2024)
    with pytest.raises(ValueError, match="probabilities"):
        calibration(
            scored.with_columns(release_xg=pl.col("release_xg").reverse().over(pl.col("release_xg").is_null())), 2025
        )
    with pytest.raises(ValueError, match="coverage"):
        calibration(scored.with_columns(release_xg=pl.lit(None)), 2025)


def test_missing_strength_keeps_every_published_shot():
    # nhl_pbp_full/play_by_play_2010.parquet, game 2009020081, projected to check_xg.COLUMNS.
    game = pl.read_parquet(FIX / "null_strength_2009020081.parquet")
    scored = nhl_xg(game, model_dir=FIX / "xg_models")
    missing = game["strength_state"].is_null() & game["xg"].is_not_null()
    assert missing.sum() > 0
    # The local offline boosters are the older version. Compare coverage and fallback,
    # not levels. The release replay checks every probability against the new boosters.
    assert scored["xg"].is_not_null().equals(game["xg"].is_not_null())
    explicit = nhl_xg(game.with_columns(pl.col("strength_state").fill_null("5v5")), model_dir=FIX / "xg_models")
    assert scored["xg"].equals(explicit["xg"])
