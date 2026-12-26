"""Decompose the observed 2024 misses using private-candidate sufficient statistics."""

import polars as pl
import pytest

from tools.models.mlb_pitching import centering


def test_2024_centering_misses_have_different_population_effects():
    frame = pl.read_csv(centering.FIX / "centering_2024.csv")
    observed = centering.decompose(frame)
    for name, n, sample_n, full, sample, mix in (
        ("mlb_stuff_plus", 705596, 38476, 100.745135, 100.755744, -0.487100),
        ("mlb_command_plus", 709224, 38584, 100.352505, 100.731434, -0.048285),
    ):
        totals = frame.filter(model=name)
        assert (totals["n"].sum(), totals["sample_n"].sum()) == (n, sample_n)
        row = observed[name]
        assert row["full_mean"] == pytest.approx(full, abs=1e-6)
        assert row["sample_mean"] == pytest.approx(sample, abs=1e-6)
        assert row["pitch_mix_shift"] == pytest.approx(mix, abs=1e-6)
        assert row["within_type_shift"] == pytest.approx(sample - full - mix, abs=1e-6)
        assert abs(row["sample_mean"] - 100) > 0.5


def test_repeated_capture_cannot_change_the_weighting():
    frame = pl.read_csv(centering.FIX / "centering_2024.csv")
    with pytest.raises(ValueError, match="pitch-type"):
        centering.decompose(pl.concat([frame, frame.head(1)]))
