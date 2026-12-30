"""The sign of Stuff+ and Command+, followed on real pitches (issue #1894).

Three numbers have to agree on who a pitch was good for:

1. the training label, Savant's per-pitch ``delta_run_exp``: runs added for the
   batting side, so LOWER is better for the pitcher;
2. the score, ``_to_plus``: turned over, so HIGHER is better for the pitcher;
3. Savant's published ``run_value_per_100``: from the pitcher's side, so HIGHER is
   better for the pitcher.

A model that predicted its label perfectly must therefore correlate positively with
the published rate as it stands. The oracle tests once negated that rate.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_command_plus import _to_plus as command_to_plus
from sportsdataverse.mlb.mlb_pitching_constants import (
    COMMAND_LEAGUE_MEAN_RV,
    COMMAND_LEAGUE_SD_RV,
    STUFF_LEAGUE_MEAN_RV,
    STUFF_LEAGUE_SD_RV,
    spearman_corr,
)
from sportsdataverse.mlb.mlb_stuff_plus import _to_plus as stuff_to_plus

FIX = "tests/fixtures/mlb_pitching"

SCALES = {
    "stuff_plus": (stuff_to_plus, STUFF_LEAGUE_MEAN_RV, STUFF_LEAGUE_SD_RV),
    "command_plus": (command_to_plus, COMMAND_LEAGUE_MEAN_RV, COMMAND_LEAGUE_SD_RV),
}


@pytest.fixture(scope="module")
def pitches() -> pl.DataFrame:
    return pl.read_parquet(f"{FIX}/pitcher_holdout_season_2024.parquet").drop_nulls("delta_run_exp")


def _label(pitches: pl.DataFrame, game_pk: int, at_bat: int, pitch: int, event: str) -> float:
    row = pitches.filter(
        (pl.col("pitcher") == 663623)
        & (pl.col("game_pk") == game_pk)
        & (pl.col("at_bat_number") == at_bat)
        & (pl.col("pitch_number") == pitch)
    )
    assert row["events"].to_list() == [event]
    return row["delta_run_exp"].item()


@pytest.mark.parametrize("score", list(SCALES))
def test_a_strikeout_scores_above_100_and_a_home_run_below(pitches, score):
    """Controls: one pitch that was good for the pitcher and one that was bad."""
    to_plus, mean, sd = SCALES[score]
    strikeout = _label(pitches, 744798, 11, 3, "strikeout")
    home_run = _label(pitches, 744810, 19, 5, "home_run")
    assert strikeout < 0 < home_run
    good, bad = to_plus(pl.Series([strikeout, home_run]).to_numpy(), mean, sd)
    assert good > 100 > bad


@pytest.mark.parametrize("score", list(SCALES))
def test_a_perfect_model_agrees_with_the_published_rate_without_a_minus_sign(pitches, score):
    to_plus, mean, sd = SCALES[score]
    perfect = pitches.with_columns(plus=pl.Series(to_plus(pitches["delta_run_exp"].to_numpy(), mean, sd)))
    arsenals = perfect.group_by("pitcher", "pitch_type").agg(pl.col("plus").mean())
    savant = pl.read_parquet(f"{FIX}/savant_pitch_arsenal_stats_2024.parquet")
    joined = arsenals.join(savant, on=["pitcher", "pitch_type"], how="inner")
    assert joined.height == 42
    rho = spearman_corr(joined["plus"].to_numpy(), joined["run_value_per_100"].to_numpy())
    assert rho > 0.99  # observed 0.998 or more; -0.99 if any link of the chain is turned over
