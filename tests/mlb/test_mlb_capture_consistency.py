"""Replay MLB source identities, counts and measurements from archived feeds."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import _common_espn_player_stats as espn
from sportsdataverse.mlb.mlb_expected_home_runs import _add_hr_bins, _eligible_batted_balls, build_hr_grid
from sportsdataverse.mlb.mlb_fielding_oaa import _prepare_oaa_frame
from sportsdataverse.mlb.mlb_player_stats import espn_mlb_player_stats
from sportsdataverse.mlb.mlb_run_expectancy import _pa_transitions
from sportsdataverse.mlb.mlb_run_values import event_run_value

FIX = Path(__file__).resolve().parents[1] / "fixtures"


@pytest.fixture(scope="module")
def balls():
    return pl.read_parquet(FIX / "mlb_fielding/bip_2024.parquet")


def test_missing_measurements_keep_the_same_hr_sample(balls):
    assert balls["launch_speed"].null_count() == 91
    clean = _eligible_batted_balls(_add_hr_bins(balls))
    binned = _add_hr_bins(balls.with_columns(pl.col("launch_speed", "launch_angle").fill_null(float("nan"))))
    keys = ["game_pk", "at_bat_number", "pitch_number"]
    assert _eligible_batted_balls(binned).select(keys).equals(clean.select(keys))
    assert build_hr_grid(binned)["n"].sum() == clean.height


def test_fielders_only_get_one_opportunity_per_pitch(balls):
    baseline = _prepare_oaa_frame(balls)
    assert 0 < baseline.height <= 20623
    assert baseline.n_unique(["game_pk", "at_bat_number", "pitch_number"]) == baseline.height
    assert _prepare_oaa_frame(pl.concat([balls, balls.head(1000)])).equals(baseline)


def test_espn_batting_counts_and_rates(monkeypatch):
    # The archived Judge box uses the same core-v2 category format as the season node.
    path = next((FIX / "espn_baseball_parsed/espn").glob("*_401701044_*_33192_statistics_0.json.gz"))
    stats = json.loads(gzip.decompress(path.read_bytes()))
    monkeypatch.setattr(espn, "_player_node", lambda url, **kw: stats)
    monkeypatch.setattr(espn, "_safe_json", lambda url, **kw: None)
    line = espn_mlb_player_stats(33192, 2025)
    cols = ["batting_hits", "batting_at_bats", "batting_avg", "batting_on_base_pct"]
    assert line.select(cols).dtypes == [pl.Float64] * 4
    assert line.select(cols).row(0) == pytest.approx((2, 3, 0.6666667, 0.8))
    assert espn_mlb_player_stats(33192, 2025, raw=True) == stats


def test_missing_interior_play_discards_only_its_half():
    game = pl.read_parquet(FIX / "mlb_game_state/pbp_corpus.parquet").filter(
        (pl.col("game_id") == "100") & (pl.col("about_inning") == 1)
    )
    played = _pa_transitions(game, False)
    assert played.height == 9
    bottom = played.filter(pl.col("half") == "bottom")
    assert bottom.height == 4
    partial = game.filter(pl.col("about_at_bat_index") != 2)
    assert _pa_transitions(partial, False).equals(bottom)


def test_run_value_signs_and_recorded_runs_by_half(balls):
    for kind, sign in [("home_run", 1), ("field_out", -1)]:
        for half in ("Top", "Bot"):
            subset = balls.filter((pl.col("inning_topbot") == half) & (pl.col("events") == kind))
            assert subset.height
            if kind == "home_run":
                assert (subset["post_bat_score"] > subset["bat_score"]).all()
            actual = event_run_value(subset, [kind])
            assert actual == pytest.approx(subset["delta_run_exp"].mean())
            assert sign * actual > 0


def test_unmeasured_automatic_strikes_do_not_change_run_values():
    pitches = pl.read_parquet(FIX / "mlb_fielding/pitches_2024-06.parquet")
    outs = pitches.filter(pl.col("events") == "strikeout")
    assert outs["delta_run_exp"].null_count() == 9
    replay = outs.with_columns(pl.col("delta_run_exp").fill_null(float("nan")))
    assert event_run_value(replay, ["strikeout"]) == pytest.approx(outs["delta_run_exp"].mean())
