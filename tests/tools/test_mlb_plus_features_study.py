"""``tools/models/mlb_plus_features_study/study.py`` on the committed real pitches."""

import json

import numpy as np
import polars as pl
import pytest

from tools.models.mlb_plus_features_study import study as s


@pytest.fixture(scope="module")
def pitches() -> pl.DataFrame:
    """Five pitchers' whole 2023 season, with the shipped and the new inputs."""
    raw = pl.read_parquet(s.FIX / "pitcher_season_pitches_2023_sample.parquet")
    return s.features(raw.filter(pl.col("game_type") == "R").sort(s.refit.KEY))


def test_the_shipped_speed_input_is_the_same_for_every_pitcher_and_the_new_one_is_not(pitches: pl.DataFrame) -> None:
    by_pitcher = pitches.group_by("pitcher").agg(pl.col("velo_z", "speed").mean())
    assert by_pitcher["velo_z"].abs().max() == pytest.approx(0, abs=1e-9)
    assert by_pitcher["speed"].max() - by_pitcher["speed"].min() > 3


def test_gaps_are_measured_from_the_most_used_fastball(pitches: pl.DataFrame) -> None:
    main = pitches.filter((pl.col("pitcher") == 669203) & (pl.col("pitch_type") == "FC"))
    sinker = pitches.filter((pl.col("pitcher") == 669203) & (pl.col("pitch_type") == "SI"))
    assert main["speed_gap"].mean() == pytest.approx(0, abs=1e-9)
    assert sinker["speed_gap"].mean() == pytest.approx(sinker["speed"].mean() - main["speed"].mean())


def test_left_handers_are_mirrored_onto_right_handers() -> None:
    raw = pl.read_parquet(s.FIX / "pitcher_holdout_season_2024.parquet")
    sinkers = s.features(raw).filter(pl.col("pitch_type") == "SI")
    hands = sinkers.group_by("p_throws").agg(pl.col("move_x", "side", "pfx_x", "release_pos_x").mean()).sort("p_throws")
    assert hands["p_throws"].to_list() == ["L", "R"]
    assert (hands["pfx_x"].sign().to_list(), hands["release_pos_x"].sign().to_list()) == ([1, -1], [1, -1])
    assert (hands["move_x"].sign().to_list(), hands["side"].sign().to_list()) == ([-1, -1], [-1, -1])


def test_hit_batters_are_on_the_inside_for_both_sides_of_the_plate(pitches: pl.DataFrame) -> None:
    hit = pitches.filter(pl.col("description") == "hit_by_pitch").group_by("stand").agg(pl.col("plate_x_away").mean())
    assert hit.height == 2 and hit["plate_x_away"].max() < 0


def test_the_smoothed_label_keeps_each_result_average(pitches: pl.DataFrame) -> None:
    frame = pitches.select(
        *s.COUNT,
        pl.col("run_value"),
        s.result_class(),
        pl.col("estimated_woba_using_speedangle").alias("xwoba"),
    ).filter(pl.col("run_value").is_not_null())
    out = s.smooth_label(frame)
    assert out["result"].null_count() == 0
    by = out.group_by("result").agg(pl.col("run_value", "smoothed").mean())
    assert np.allclose(by["run_value"].to_numpy(), by["smoothed"].to_numpy())
    assert out["smoothed"].std() < out["run_value"].std()


def test_the_committed_result_follows_the_plan() -> None:
    result = json.loads((s.HERE / "result.json").read_bytes())
    for model in s.MODELS:
        r = result[model]
        shipped = r["existing"]["shipped"]
        assert shipped["rho"] == pytest.approx({"stuff": -0.22113, "command": -0.06025}[model], abs=1e-4)
        gain, verdict = r["league"]["gain"], r["verdict"]
        assert verdict["a_existing_checks"] == all(v for k, v in r["existing"]["new"].items() if k.endswith("_ok"))
        assert verdict["b_league_gain"] == (gain["shipped"]["range"][0] > 0 and gain["type"]["range"][0] > 0)
        assert verdict["c_rmse"] == (r["rmse"]["new"] < r["rmse"]["type"])
        assert verdict["d_new_pitchers"] == (r["new_pitchers"]["rho"]["new"]["range"][0] > 0)
        assert verdict["better"] == all(v for k, v in verdict.items() if k != "better")


def test_the_holdout_is_scored_once(tmp_path) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(SystemExit, match="one look"):
        s.holdout(tmp_path)
