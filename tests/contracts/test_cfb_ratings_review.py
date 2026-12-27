"""Offline evidence from the two independent pregame fitting snapshots."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_ratings_review import review

CAPTURE = Path(__file__).parents[1] / "fixtures" / "cfb_ratings_review"


def _inputs():
    return {
        "candidate": json.loads((CAPTURE / "pregame_fit.json").read_bytes()),
        "frame": pl.read_parquet(CAPTURE / "identified.parquet"),
        "ratings": pl.read_parquet(CAPTURE / "ratings.parquet"),
        "gop": json.loads((CAPTURE / "gop_pregame_fit.json").read_bytes()),
        "independent": pl.read_parquet(CAPTURE / "gop.parquet"),
    }


def test_frozen_training_and_shared_holdout():
    result = review(**_inputs())
    assert result["decision"] == "hold"
    assert (result["training_games"], result["holdout_2025"]) == (1763, 607)
    assert (result["gop_training_games"], result["gop_holdout_2024_2025"]) == (5674, 1202)
    # Rounded output from the independent gop_holdout_compare producer.
    assert result["gop_candidate"]["mae"] == pytest.approx(12.8228, abs=0.00005)
    assert result["gop_candidate"]["brier"] == pytest.approx(0.1947, abs=0.00005)
    assert result["gop_candidate"]["slope"] == pytest.approx(0.934, abs=0.0005)
    assert result["gop_frozen_baseline"]["mae"] == pytest.approx(13.0776, abs=0.00005)


def test_stale_and_mixed_evidence_is_rejected():
    args = _inputs()
    frame = args["frame"]
    with pytest.raises(ValueError, match="cached games"):
        review(**{**args, "frame": frame.slice(1)})
    with pytest.raises(ValueError, match="rating engine"):
        review(**{**args, "frame": frame.with_columns(pl.lit(None).alias("_ratings_engine_home_metadata"))})
    with pytest.raises(ValueError, match="as-of"):
        review(**{**args, "frame": frame.with_columns(week=pl.col("week") + 1)})
    with pytest.raises(ValueError, match="holdout"):
        review(**{**args, "candidate": {**args["candidate"], "holdout_seasons": [2024]}})


def test_sorted_fit_digest_cannot_hide_reordered_holdouts():
    args = _inputs()
    args["independent"] = args["independent"].reverse()
    with pytest.raises(ValueError, match="holdout order"):
        review(**args)
    args["frame"] = args["frame"].reverse()
    with pytest.raises(ValueError, match="holdout order"):
        review(**args)
