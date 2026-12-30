"""Verify the paired game replay on scored 2026 splitters and measured 2024 type summaries."""

import numpy as np
import polars as pl
import pytest
from scipy.stats import spearmanr

from tools.models.mlb_pitching import type_ranks as ranks


def test_splitters_preserve_the_pitcher_sign_and_whole_games():
    root = ranks.ev.FIX
    scores = pl.read_parquet(root / "forward/replay/stuff_splitters_2026.parquet")
    board = pl.read_parquet(root / "savant_pitch_arsenal_stats_2026.parquet").join(
        scores.select(*ranks.ev.KEYS, "source_n").unique(), on=ranks.ev.KEYS, validate="1:1"
    )
    events = scores.drop("source_n")
    result = ranks.by_type(events, board)
    assert (result["matched"], result["equal_counts"], result["games"]) == (8, 7, 242)
    assert result["incomplete_draws"] == 0
    assert result["savant"]["change"]["interval"] == pytest.approx([-10 / 7, -5 / 7])
    assert result["event_prevention"]["change"]["interval"] == pytest.approx([-39 / 28, 10 / 28])
    paired = ranks.ev._arsenals(events).join(board, on=ranks.ev.KEYS).filter(pl.col("n") == pl.col("pitches"))
    for side in ranks.ev.SIDES:
        for target, column in (("savant", "run_value_per_100"), ("event_prevention", "saved")):
            rho = spearmanr(paired[side], paired[column]).statistic
            assert result[target][side]["rho"] == pytest.approx(rho)
    assert ranks.by_type(events.reverse(), board.reverse()) == result
    with pytest.raises(ValueError, match="unique game"):
        ranks.by_type(pl.concat([events, events.head(1)]), board)


@pytest.mark.parametrize("model", sorted(ranks.refit.FEATURES))
def test_mix_and_within_type_movement_sum_to_the_observed_change(model):
    data = pl.read_csv(ranks.ev.FIX / "centering_2024.csv").filter(model=model)
    full = data.select("pitch_type", "n", candidate="mean")
    sample = data.filter(pl.col("sample_n") > 0).select("pitch_type", n="sample_n", candidate="sample_mean")
    movement = ranks.centering(full, sample)
    observed = np.average(sample["candidate"], weights=sample["n"]) - np.average(full["candidate"], weights=full["n"])
    assert sum(movement.values()) == pytest.approx(observed)
    reverse = ranks.centering(sample, full)
    assert reverse == pytest.approx({k: -v for k, v in movement.items()})


def test_sparse_totals_keep_each_pitcher_and_game_in_order():
    scores = pl.read_parquet(ranks.ev.FIX / "forward/replay/stuff_splitters_2026.parquet").reverse()
    pitchers, i = np.unique(scores["pitcher"].to_numpy(), return_inverse=True)
    games, j = np.unique(scores["game_pk"].to_numpy(), return_inverse=True)
    # Each unit weight selects one recorded game, without resampling or mixing pitchers.
    weights = np.eye(len(games))
    rows = scores.with_columns(n=pl.lit(1))
    for key in ("n", "run_value", *ranks.ev.SIDES):
        totals = ranks._weighted_totals(rows[key].to_numpy(), i, j, len(pitchers), weights)
        expected = np.zeros((len(games), len(pitchers)))
        grouped = rows.group_by("game_pk", "pitcher").agg(pl.col(key).sum())
        for game, pitcher, value in grouped.iter_rows():
            expected[np.searchsorted(games, game), np.searchsorted(pitchers, pitcher)] = value
        np.testing.assert_allclose(totals, expected, atol=1e-12)
