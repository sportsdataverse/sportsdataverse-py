"""Replay the pitcher-level holdout against both registered model artifacts."""

import json

import numpy as np
import polars as pl
import pytest
from scipy.stats import spearmanr

from tools.models.mlb_pitching import forward_review as review

BASE = review.ev.FIX / "forward"


@pytest.mark.parametrize("run", ["original", "replay"])
@pytest.mark.parametrize("model", sorted(review.ev.FLOORS))
def test_registered_forward_signal(run, model):
    cards = review.CARDS / "replay" if run == "replay" else review.CARDS
    path = BASE / run
    card = json.loads((cards / f"{model}.card.json").read_bytes())
    result = json.loads((path / "review.json").read_bytes())[model]
    assert result["partition_sha256"] == card["partition_sha256"] == review.refit.partition_digest()
    assert result["candidate_sha256"] == card["sha256"]
    assert result["shipped_sha256"] == review.refit.digest(review.ev.SHIPPED / f"{model}.ubj")
    assert result["passes_calibration_and_rank"] is False
    assert result["regression"]["candidate"]["calibrated"] is False
    for year, count in [("2025", 495), ("2026", 514)]:
        report = result[year]
        assert report["reference_sha256"] == review.refit.digest(
            review.ev.FIX / f"savant_pitch_arsenal_stats_{year}.parquet"
        )
        assert report["eligible"] == card["coverage"][year]["usable"]
        assert report["matched"] == count
        assert report["candidate"]["rmse"] == pytest.approx(card["holdout_metrics"][year]["rmse"], abs=1e-12, rel=0)
        for side in review.ev.SIDES:
            s = report[side]
            assert s["calibrated"] is (abs(s["mean_plus"] - 100) <= 0.5)
            assert s["passes_rank"] is (s["signed_rho"] >= review.ev.FLOORS[model])
    data = pl.read_csv(path / f"{model}_returners.csv")
    actual = review.paired(data)
    assert actual["returners"] == 324
    for name in ("shipped", "candidate"):
        direct = spearmanr(data[name], data["saved_next"]).statistic
        assert actual[name] == pytest.approx(direct)
    for key, value in actual.items():
        np.testing.assert_allclose(result["forward"][key], value, atol=1e-12, rtol=0)
    lo, hi = actual["change_interval_95"]
    assert lo < 0 < hi


def test_duplicate_pitcher_cannot_receive_extra_weight():
    data = pl.read_csv(BASE / "original" / "mlb_command_plus_returners.csv")
    with pytest.raises(ValueError, match="unique returning"):
        review.paired(pl.concat([data, data.head(1)]))


def test_mixing_candidates_across_runs_is_rejected(tmp_path):
    assert review._registered(review.CARDS)
    assert review._registered(review.CARDS / "replay")
    for name, directory in (("mlb_stuff_plus", review.CARDS), ("mlb_command_plus", review.CARDS / "replay")):
        file = f"{name}.card.json"
        (tmp_path / file).write_bytes((directory / file).read_bytes())
    with pytest.raises(ValueError, match="complete registered"):
        review._registered(tmp_path)


def test_wrong_season_cannot_replace_the_pitcher_reference(tmp_path):
    boards = review._references(review.ev.FIX)
    (tmp_path / boards[2025].name).write_bytes(boards[2026].read_bytes())
    with pytest.raises(ValueError, match="Wrong Savant"):
        review._references(tmp_path)


def test_replay_changes_predictions_on_the_same_returners():
    results = review.compare_registered()
    for model, maximum in (("mlb_stuff_plus", 5.673388364925103), ("mlb_command_plus", 0.08914358948477741)):
        result = results[model]
        assert result["pitchers"] == 324 and not result["same_bytes"]
        delta = result["max_absolute_delta"]
        assert max(delta["candidate"], delta["candidate_next"]) == pytest.approx(maximum)
        assert max(delta["shipped"], delta["shipped_next"]) < 1e-12


def test_replay_aligns_pitchers_and_rejects_incomplete_samples():
    frame = pl.read_csv(BASE / "original" / "mlb_command_plus_returners.csv")
    assert not any(review.replay_deltas(frame, frame.reverse()).values())
    with pytest.raises(ValueError, match="Different pitcher"):
        review.replay_deltas(frame, frame.slice(1))
    with pytest.raises(ValueError, match="unique returning"):
        review.replay_deltas(frame, pl.concat([frame, frame.head(1)]))


def test_ordered_inputs_are_bound_to_the_complete_registered_replay(tmp_path):
    replay = review.CARDS / "replay"
    evidence = json.loads((replay / "ordered_inputs.json").read_bytes())
    for model in review.refit.FEATURES:
        name = f"{model}.card.json"
        fields = json.loads((replay / name).read_bytes())
        assert set(evidence[model]) == {"ordered_inputs_sha256", "numpy"}
        assert not fields.keys() & evidence[model].keys()
        digests = evidence[model]["ordered_inputs_sha256"]
        assert set(map(int, digests)) == set(range(2015, 2027))
        assert all(set(values) == {"events", "features", "target"} for values in digests.values())
        (tmp_path / name).write_text(json.dumps({**fields, **evidence[model]}))
    cards = review._registered(tmp_path)
    name = "mlb_command_plus.card.json"
    # Mixing independently valid cards invalidates the pair.
    (tmp_path / name).write_bytes((replay / name).read_bytes())
    with pytest.raises(ValueError, match="registered candidate pair"):
        review._registered(tmp_path)
    command = cards["mlb_command_plus"]
    command["ordered_inputs_sha256"] = cards["mlb_stuff_plus"]["ordered_inputs_sha256"]
    (tmp_path / name).write_text(json.dumps(command))
    with pytest.raises(ValueError, match="registered candidate pair"):
        review._registered(tmp_path)
