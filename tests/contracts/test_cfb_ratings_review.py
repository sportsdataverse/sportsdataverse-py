"""Offline evidence from the two independent pregame fitting snapshots."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_ratings_review import _digest, review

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


@pytest.mark.parametrize("manifest,games", [("candidate", "frame"), ("gop", "independent")])
def test_rewritten_games_cannot_be_certified_by_rewriting_the_manifest(manifest, games):
    args = _inputs()
    changed = args[games].with_columns(net_adj_epa_home=pl.col("net_adj_epa_home").reverse())
    args[games] = changed
    args[manifest]["gop_frame_sha256"] = _digest(changed)
    with pytest.raises(ValueError, match="frozen GOP fingerprint"):
        review(**args)


def test_team_and_rating_swapped_together_still_fail_pregame_identity():
    args = _inputs()
    args["frame"] = args["frame"].with_columns(
        home_id=pl.col("away_id"),
        away_id=pl.col("home_id"),
        rt_adj_net_home=pl.col("rt_adj_net_away"),
        rt_adj_net_away=pl.col("rt_adj_net_home"),
    )
    with pytest.raises(ValueError, match="pregame matchups"):
        review(**args)


@pytest.mark.parametrize("damage", ["missing", "duplicate", "changed"])
def test_even_unjoined_weekly_rows_are_checked(damage):
    args = _inputs()
    ratings = args["ratings"]
    # A game has two input ratings. The full panel includes many other snapshots.
    games = args["frame"]
    used = pl.concat([games.select("season", "week", team_id=f"{side}_id") for side in ("home", "away")])
    unused = (
        ratings.with_row_index("idx")
        .select(
            "idx", "season", week=pl.col("through_week").cast(pl.Int64) + 1, team_id=pl.col("team_id").cast(pl.Int64)
        )
        .join(used, on=["season", "week", "team_id"], how="anti")
    )
    row = unused["idx"][0]
    remaining = ratings.filter(pl.int_range(pl.len()) != row)
    if damage == "missing":
        args["ratings"] = remaining
    elif damage == "duplicate":
        args["ratings"] = pl.concat([remaining, remaining.head(1)])
    else:
        args["ratings"] = ratings.with_columns(
            adj_net=pl.when(pl.int_range(pl.len()) == row).then(pl.col("adj_net") + 0.001).otherwise(pl.col("adj_net"))
        )
    with pytest.raises(ValueError, match="weekly ratings"):
        review(**args)


@pytest.mark.parametrize(
    "model,key,value",
    [
        ("candidate", "n_train", 1763.0),
        ("candidate", "margin_sd", False),
        ("candidate", "hfa_points", float("nan")),
        ("gop", "net_points_scale", 0),
        ("gop", "margin_sd", float("inf")),
    ],
)
def test_invalid_fit_inputs_block_the_review(model, key, value):
    args = _inputs()
    fit = args[model] if model == "candidate" else args[model]["gop_net_adj_epa"]
    fit[key] = value
    with pytest.raises(ValueError, match="cohort|coefficient"):
        review(**args)


def test_season_errors_reconcile_to_the_independent_pooled_holdout():
    args = _inputs()
    result = review(**{**args, "ratings": args["ratings"].reverse()})
    years = result["gop_by_season"]
    assert {year: values["games"] for year, values in years.items()} == {"2024": 595, "2025": 607}
    for model in ("gop_candidate", "gop_frozen_baseline"):
        for metric in ("mae", "brier"):
            total = sum(values["games"] * values[model][metric] for values in years.values())
            assert total / result["gop_holdout_2024_2025"] == pytest.approx(result[model][metric])
