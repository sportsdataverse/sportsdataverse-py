"""Reconstruct the incumbent scores on the two observed curveball gaps."""

import pytest

from tools.models.mlb_pitching import component_audit


def test_largest_signed_gaps_preserve_counts_and_pitcher_orientation():
    evidence = component_audit.audit()
    cases = [
        ("mlb_stuff_plus", 607625, 503, 33, 37, 3, "pfx_x_z", -2.525668, 97.925049),
        ("mlb_command_plus", 605483, 462, 20, 41, 1, "plate_x_abs", -3.181103, 98.149389),
    ]
    for name, pitcher, pitches, games, plus_rank, rank, feature, points, score in cases:
        row = evidence[name]
        assert (row["pitcher"], row["pitch_type"], row["games"]) == (pitcher, "CU", games)
        assert row["count"] == row["pitches"] == row[name + "_n"] == pitches
        assert row["matched_arsenals"] == 42
        assert row["plus_rank"] == plus_rank
        assert row["pitcher_rank"] == row["event_rank"] == rank
        assert row["points"][feature] == pytest.approx(points, abs=0.0001)
        assert row["mean_plus"] == pytest.approx(score, abs=0.0001)
        assert row["bias_plus"] + sum(row["points"].values()) == pytest.approx(score, abs=0.0001)
        lower, upper = row["game_interval"]
        assert lower < score < upper < 100
