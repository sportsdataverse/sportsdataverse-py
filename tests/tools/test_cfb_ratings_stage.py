"""Regression checks on the frozen CFB producer and pre-stamp consumer captures."""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_ratings_stage import _input_deltas, check_asset

FIX = Path(__file__).parents[1] / "fixtures"


def test_stage_requires_the_published_team_week_keys_and_finite_values():
    weekly = pl.read_parquet(FIX / "cfb_ratings_review/ratings.parquet").filter(pl.col("season") == 2024)
    original = pl.read_parquet(FIX / "cfb_prediction/ratings_weekly_2024.parquet")
    assert check_asset(weekly.reverse(), original, 2024, weekly=True) == "adj-epa-margin-2026-11-25"
    with pytest.raises(ValueError, match="published keys"):
        check_asset(weekly.slice(1), original, 2024, weekly=True)
    with pytest.raises(ValueError, match="finite"):
        check_asset(weekly.with_columns(adj_net=pl.lit(float("nan"))), original, 2024, weekly=True)


def test_stage_checks_both_sides_against_the_previous_week():
    games = pl.read_parquet(FIX / "cfb_ratings_review/identified.parquet")
    weekly = pl.read_parquet(FIX / "cfb_ratings_review/ratings.parquet").filter(pl.col("season") == 2025)
    assert _input_deltas(games, weekly, 2025) == {"games": 607, "changed_games": 0, "max_abs_change": 0}
    with pytest.raises(ValueError, match="preceding-week"):
        _input_deltas(games, weekly.filter(pl.col("through_week") != 5), 2025)
    other = weekly.with_columns(adj_net=pl.col("adj_net").reverse())
    report = _input_deltas(games, other, 2025)
    assert report == _input_deltas(games.reverse(), other.reverse(), 2025)
    changed = report["changed_inputs"]
    assert report["changed_games"] == len({entry["game_id"] for entry in changed}) > 0
    assert {entry["side"] for entry in changed} == {"home", "away"}
    game = games.filter(pl.col("game_id") == changed[0]["game_id"]).row(0, named=True)
    item = changed[0]
    assert item["team_id"] == game[item["side"] + "_id"]
    assert item["through_week"] == game["week"] - 1
    assert item["frozen"] == game["rt_adj_net_" + item["side"]]
    assert item["adj_net"] != item["frozen"]


def test_public_audit_keeps_unknown_engines_blocked_even_when_inputs_match(tmp_path, monkeypatch, capsys):
    import json
    import sys
    from tools.validation.cfb_ratings_stage import main

    panel = pl.read_parquet(FIX / "cfb_ratings_review/ratings.parquet")
    for season in (2024, 2025):
        rows = panel.filter(pl.col("season") == season)
        rows.write_parquet(tmp_path / f"cfb_ratings_weekly_{season}.parquet")
        rows.filter(pl.col("through_week") == rows["through_week"].max()).drop("through_week").write_parquet(
            tmp_path / f"cfb_ratings_{season}.parquet"
        )
    monkeypatch.setattr(sys, "argv", ["stage", str(tmp_path)])
    legacy = FIX / "cfb_prediction/ratings_weekly_2024.parquet"
    (tmp_path / "cfb_ratings_weekly_2024.parquet").write_bytes(legacy.read_bytes())
    assert main() == 1
    report = json.loads(capsys.readouterr().out)
    assert len(report["assets"]) == 6
    assert "ratings_engine" in report["assets"]["cfb_ratings_weekly_2024.parquet"]["error"]
    assert report["training_2024"]["games"] == 595
    assert report["training_2024"]["changed_games"] > 0
    assert report["training_2024"]["first_changed_through_week"] == min(
        item["through_week"] for item in report["training_2024"]["changed_inputs"]
    )
    assert "error" in report["assets"]["cfb_ratings_2026.parquet"]
    assert report["published_holdout"]["changed_games"] == 0
    assert report["assets"]["cfb_ratings_weekly_2025.parquet"]["engine"] == "adj-epa-margin-2026-11-25"

    weekly = tmp_path / "cfb_ratings_weekly_2025.parquet"
    rows.filter(pl.col("through_week") != 5).write_parquet(weekly)
    assert main() == 1
    report = json.loads(capsys.readouterr().out)
    assert "preceding-week" in report["published_holdout"]["error"]
    assert len(report["assets"]) == 6
