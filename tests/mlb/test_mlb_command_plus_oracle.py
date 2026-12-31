"""Command+/Location+ (②) oracle gate — the Phase 3 gate.

Validates the bundled Command+ model against REAL committed Savant captures,
mirroring the Stuff+ oracle gate's design (see
``tests/mlb/test_mlb_stuff_plus_oracle.py`` for the full rationale on fixture
choice and the pitch-level-vs-arsenal-level calibration distinction):

(a) internal calibration — the pitch-level mean ``command_plus`` over
``pitcher_holdout_season_2024.parquet`` matches 100 to float precision (the
centering constants were computed from this exact population).

(b) directional sanity — a hand-computed synthetic check that an in-zone,
corner-painted pitch scores a higher ``command_plus`` than a middle-middle
pitch of the same type. This is the cleanest, most direct validation of the
model's core behavior (unambiguous ground truth, no proxy-oracle noise).

(c) skill — Spearman(``command_plus``, Savant arsenal ``run_value_per_100``) on
qualified (>=10-pitch) arsenals.

**The shipped model fails leg (c)** (issue #1894). Savant's rate is written from
the pitcher's side, as ``command_plus`` is: higher is better for the pitcher.
Until December 2026 this file compared with the NEGATED rate and passed at
+0.060; the right comparison gives -0.060 against a floor of +0.04. The sign is
followed from the training label to the published rate in
``tests/mlb/test_mlb_plus_sign_chain.py``, and the scaling is right. The check is
a strict expected failure. It is also a weak one: 42 arsenals, and Savant's rate
includes stuff, sequencing and count, which Command+ leaves out on purpose. On
the 2025 and 2026 holdouts the same model clears the floor
(``tests/contracts/test_pitcher_reference.py``).

**Floor rule**: never lower the floor to pass.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
from sportsdataverse.mlb.mlb_pitch_features import pitch_features
from sportsdataverse.mlb.mlb_pitching_constants import spearman_corr

FIX = "tests/fixtures/mlb_pitching"

#: Lowest Spearman(command_plus, run_value_per_100) a Command+ model may ship with,
#: on qualified (>=10-pitch) arsenals of the held-out 2024 population. The join uses
#: Savant's RATE, not the counting ``run_value``, which carries usage as well.
FLOOR_RV = 0.04

#: What the shipped model scores on that comparison: just the wrong side of zero.
OBSERVED_RV = -0.0602

MIN_ARSENAL_PITCHES = 10


def test_command_plus_mean_is_100_internal_calibration():
    fixture = pl.read_parquet(f"{FIX}/pitcher_holdout_season_2024.parquet")
    feats = pitch_features(fixture)
    pitch_level = mlb_command_plus(feats, level="pitch")
    assert abs(pitch_level["command_plus"].mean() - 100.0) <= 0.5


def test_command_plus_corner_pitch_scores_above_middle_middle():
    """Direct, unambiguous sanity check: same pitch type/count, one painted to
    the top-away corner (still in zone) vs one center-cut -- the corner pitch
    must score higher. No external oracle, no small-sample noise."""
    df = pl.DataFrame(
        {
            "pitcher": [1, 1],
            "batter": [9, 9],
            "game_pk": [1, 1],
            "pitch_type": ["FF", "FF"],
            "stand": ["R", "R"],
            "p_throws": ["R", "R"],
            "plate_x": [0.75, 0.0],
            "plate_z": [3.3, 2.5],
            "sz_top": [3.5, 3.5],
            "sz_bot": [1.5, 1.5],
            "balls": [0, 0],
            "strikes": [0, 0],
            "delta_run_exp": [0.0, 0.0],
            "game_type": ["R", "R"],
        }
    )
    out = mlb_command_plus(pitch_features(df))
    corner, middle = out.row(0, named=True), out.row(1, named=True)
    assert corner["command_plus"] > middle["command_plus"]


def _arsenals_with_savant_rate() -> pl.DataFrame:
    feats = pitch_features(pl.read_parquet(f"{FIX}/pitcher_holdout_season_2024.parquet"))
    pitch_level = mlb_command_plus(feats, level="pitch")
    arsenal = pitch_level.group_by("pitcher", "pitch_type").agg(pl.col("command_plus").mean(), pl.len().alias("n"))
    arsenal = arsenal.filter(pl.col("n") >= MIN_ARSENAL_PITCHES)
    savant = pl.read_parquet(f"{FIX}/savant_pitch_arsenal_stats_2024.parquet")
    assert arsenal.schema["pitcher"] == savant.schema["pitcher"]
    return arsenal.join(
        savant.select("pitcher", "pitch_type", "run_value_per_100"), on=["pitcher", "pitch_type"], how="inner"
    )


def test_command_plus_rank_correlation_is_the_known_wrong_way():
    """The evidence behind the expected failure below: the join holds and the value is reproducible."""
    joined = _arsenals_with_savant_rate()
    assert joined.height == 42
    corr = spearman_corr(joined["command_plus"].to_numpy(), joined["run_value_per_100"].to_numpy())
    assert corr == pytest.approx(OBSERVED_RV, abs=0.005)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="issue #1894: the shipped Command+ model ranks the 2024 arsenals the wrong way (-0.060, floor +0.04)",
)
def test_command_plus_spearman_vs_savant_arsenal_run_value():
    joined = _arsenals_with_savant_rate()
    # Both sides are "higher is better for the pitcher": never negate either one.
    corr = spearman_corr(joined["command_plus"].to_numpy(), joined["run_value_per_100"].to_numpy())
    assert corr >= FLOOR_RV
